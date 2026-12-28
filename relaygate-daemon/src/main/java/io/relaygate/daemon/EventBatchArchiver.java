package io.relaygate.daemon;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Asynchronous bounded batch archiver shipping Daemon output events to {@code relaygate-control}
 * ({@code POST /api/v1/events/batch}) without blocking real-time WebSocket streaming.
 */
public class EventBatchArchiver implements AutoCloseable {

    private static final int MAX_BATCH_SIZE = 50;
    private static final long FLUSH_INTERVAL_MS = 500;

    private final URI batchEndpoint;
    private final AtomicReference<String> bearerToken;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final BlockingQueue<Map<String, Object>> queue;
    private final ScheduledExecutorService flusher;

    public EventBatchArchiver(String controlBaseUrl, String bearerToken) {
        String normalized = controlBaseUrl.endsWith("/")
                ? controlBaseUrl.substring(0, controlBaseUrl.length() - 1)
                : controlBaseUrl;
        this.batchEndpoint = URI.create(normalized + "/api/v1/events/batch");
        this.bearerToken = new AtomicReference<>(bearerToken);
        this.httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        this.objectMapper = new ObjectMapper();
        this.queue = new LinkedBlockingQueue<>(4_096);
        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "daemon-event-archiver");
            t.setDaemon(true);
            return t;
        });
        this.flusher.scheduleWithFixedDelay(this::flushBatch, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void updateBearerToken(String token) {
        this.bearerToken.set(token);
    }

    public void enqueue(String channel, long seq, String messageId, String senderId, Object payload, long ts) {
        Map<String, Object> item = Map.of(
                "channel", channel,
                "seq", seq,
                "messageId", messageId,
                "senderId", senderId,
                "payload", payload,
                "serverTimestamp", ts);
        if (!queue.offer(item)) {
            System.err.println("[daemon-archiver] queue full, dropping cold archive for " + messageId);
            return;
        }
        if (queue.size() >= MAX_BATCH_SIZE) {
            flusher.execute(this::flushBatch);
        }
    }

    void flushBatch() {
        List<Map<String, Object>> batch = new ArrayList<>(MAX_BATCH_SIZE);
        queue.drainTo(batch, MAX_BATCH_SIZE);
        if (batch.isEmpty()) {
            return;
        }
        try {
            String body = objectMapper.writeValueAsString(Map.of("events", batch));
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(batchEndpoint)
                    .timeout(Duration.ofSeconds(3))
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body));
            String token = bearerToken.get();
            if (token != null && !token.isBlank()) {
                reqBuilder.header("Authorization", "Bearer " + token);
            }
            HttpResponse<String> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 300) {
                System.err.println("[daemon-archiver] batch archive status=" + resp.statusCode());
            }
        } catch (Exception e) {
            System.err.println("[daemon-archiver] batch archive failed: " + e.getMessage());
        }
    }

    @Override
    public void close() {
        flushBatch();
        flusher.shutdownNow();
    }
}
