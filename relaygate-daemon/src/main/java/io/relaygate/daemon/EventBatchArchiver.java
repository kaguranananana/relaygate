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
import java.util.function.Supplier;

/**
 * Asynchronous bounded batch archiver shipping Daemon output events to {@code relaygate-control}
 * ({@code POST /api/v1/events/batch}) without blocking real-time WebSocket streaming.
 *
 * <p>Supports bounded backoff retries on transient HTTP/IO errors and automatic bearer token
 * refresh on HTTP 401 so long-lived daemons (>24h JWT TTL) never silently drop cold archives.</p>
 */
public class EventBatchArchiver implements AutoCloseable {

    private static final int MAX_BATCH_SIZE = 50;
    private static final long FLUSH_INTERVAL_MS = 500;
    private static final int DEFAULT_MAX_ATTEMPTS = 3;
    private static final long DEFAULT_RETRY_BACKOFF_MS = 250L;

    private final URI batchEndpoint;
    private final AtomicReference<String> bearerToken;
    private final Supplier<String> tokenRefresher;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper;
    private final BlockingQueue<Map<String, Object>> queue;
    private final ScheduledExecutorService flusher;
    private final int maxAttempts;
    private final long retryBackoffMs;

    public EventBatchArchiver(String controlBaseUrl, String bearerToken) {
        this(controlBaseUrl, bearerToken, null);
    }

    public EventBatchArchiver(String controlBaseUrl, String bearerToken, Supplier<String> tokenRefresher) {
        this(controlBaseUrl, bearerToken, tokenRefresher,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build(),
                DEFAULT_MAX_ATTEMPTS, DEFAULT_RETRY_BACKOFF_MS, true);
    }

    EventBatchArchiver(String controlBaseUrl,
                       String bearerToken,
                       Supplier<String> tokenRefresher,
                       HttpClient httpClient,
                       int maxAttempts,
                       long retryBackoffMs,
                       boolean startScheduler) {
        String normalized = controlBaseUrl.endsWith("/")
                ? controlBaseUrl.substring(0, controlBaseUrl.length() - 1)
                : controlBaseUrl;
        this.batchEndpoint = URI.create(normalized + "/api/v1/events/batch");
        this.bearerToken = new AtomicReference<>(bearerToken);
        this.tokenRefresher = tokenRefresher;
        this.httpClient = httpClient;
        this.objectMapper = new ObjectMapper();
        this.queue = new LinkedBlockingQueue<>(4_096);
        this.maxAttempts = Math.max(1, maxAttempts);
        this.retryBackoffMs = Math.max(0L, retryBackoffMs);
        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "daemon-event-archiver");
            t.setDaemon(true);
            return t;
        });
        if (startScheduler) {
            this.flusher.scheduleWithFixedDelay(this::flushBatch, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
        }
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

    boolean flushBatch() {
        List<Map<String, Object>> batch = new ArrayList<>(MAX_BATCH_SIZE);
        queue.drainTo(batch, MAX_BATCH_SIZE);
        if (batch.isEmpty()) {
            return true;
        }
        String body;
        try {
            body = objectMapper.writeValueAsString(Map.of("events", batch));
        } catch (Exception e) {
            System.err.println("[daemon-archiver] batch serialization failed: " + e.getMessage());
            return false;
        }

        boolean refreshedFor401 = false;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(batchEndpoint)
                        .timeout(Duration.ofSeconds(3))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body));
                String token = bearerToken.get();
                if (token != null && !token.isBlank()) {
                    reqBuilder.header("Authorization", "Bearer " + token);
                }
                HttpResponse<String> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
                int status = resp.statusCode();
                if (status >= 200 && status < 300) {
                    return true;
                }
                if (status == 401 && tokenRefresher != null && !refreshedFor401) {
                    refreshedFor401 = true;
                    String refreshed = refreshTokenSafely();
                    if (refreshed != null && !refreshed.isBlank()) {
                        bearerToken.set(refreshed);
                        // Do not count the 401 auth recovery against transient retry budget
                        attempt--;
                        continue;
                    }
                }
                boolean retryable = status == 429 || status >= 500;
                if (!retryable || attempt == maxAttempts) {
                    System.err.println("[daemon-archiver] batch archive failed status=" + status
                            + " attempt=" + attempt + "/" + maxAttempts + " size=" + batch.size());
                    return false;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            } catch (Exception e) {
                if (attempt == maxAttempts) {
                    System.err.println("[daemon-archiver] batch archive failed after " + attempt
                            + " attempts: " + e.getMessage());
                    return false;
                }
            }
            sleepBackoff(attempt);
        }
        return false;
    }

    private String refreshTokenSafely() {
        try {
            return tokenRefresher.get();
        } catch (Exception e) {
            System.err.println("[daemon-archiver] token refresh failed: " + e.getMessage());
            return null;
        }
    }

    private void sleepBackoff(int attempt) {
        if (retryBackoffMs <= 0L) {
            return;
        }
        try {
            Thread.sleep(retryBackoffMs * (1L << Math.min(attempt - 1, 4)));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        // Stop scheduling new ticks and let any in-flight HTTP POST finish before draining remaining items.
        flusher.shutdown();
        try {
            flusher.awaitTermination(3, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            flusher.shutdownNow();
        }
        // Drain up to 20 pending batches on graceful shutdown so tail events aren't dropped.
        for (int i = 0; i < 20 && !queue.isEmpty(); i++) {
            if (!flushBatch()) {
                break;
            }
        }
    }
}
