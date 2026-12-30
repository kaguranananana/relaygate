package io.relaygate.daemon;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Asynchronous bounded batch archiver shipping Daemon events to Control ({@code POST /api/v1/events/batch}). */
public class EventBatchArchiver implements AutoCloseable {

    private static final int MAX_BATCH_SIZE = 50;
    private static final long FLUSH_INTERVAL_MS = 500;

    private final URI batchEndpoint;
    private final AtomicReference<String> bearerToken;
    private final Supplier<String> tokenRefresher;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final BlockingQueue<Map<String, Object>> queue = new LinkedBlockingQueue<>(4_096);
    private final ScheduledExecutorService flusher = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "daemon-event-archiver"); t.setDaemon(true); return t;
    });
    private final int maxAttempts;
    private final long retryBackoffMs;

    public EventBatchArchiver(String controlBaseUrl, String bearerToken) { this(controlBaseUrl, bearerToken, null); }

    public EventBatchArchiver(String controlBaseUrl, String bearerToken, Supplier<String> tokenRefresher) {
        this(controlBaseUrl, bearerToken, tokenRefresher,
                HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build(), 3, 250L, true);
    }

    EventBatchArchiver(String controlBaseUrl, String bearerToken, Supplier<String> tokenRefresher,
                       HttpClient httpClient, int maxAttempts, long retryBackoffMs, boolean startScheduler) {
        String base = controlBaseUrl.endsWith("/") ? controlBaseUrl.substring(0, controlBaseUrl.length() - 1) : controlBaseUrl;
        this.batchEndpoint = URI.create(base + "/api/v1/events/batch");
        this.bearerToken = new AtomicReference<>(bearerToken);
        this.tokenRefresher = tokenRefresher;
        this.httpClient = httpClient;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.retryBackoffMs = Math.max(0L, retryBackoffMs);
        if (startScheduler) flusher.scheduleWithFixedDelay(this::flushBatch, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void updateBearerToken(String token) { this.bearerToken.set(token); }

    public void enqueue(String channel, long seq, String messageId, String senderId, Object payload, long ts) {
        if (!queue.offer(Map.of("channel", channel, "seq", seq, "messageId", messageId,
                "senderId", senderId, "payload", payload, "serverTimestamp", ts))) {
            System.err.println("[daemon-archiver] queue full, dropping cold archive for " + messageId);
            return;
        }
        if (queue.size() >= MAX_BATCH_SIZE) flusher.execute(this::flushBatch);
    }

    boolean flushBatch() {
        List<Map<String, Object>> batch = new ArrayList<>(MAX_BATCH_SIZE);
        queue.drainTo(batch, MAX_BATCH_SIZE);
        if (batch.isEmpty()) return true;
        String body;
        try { body = objectMapper.writeValueAsString(Map.of("events", batch)); }
        catch (Exception e) { System.err.println("[daemon-archiver] serialize failed: " + e.getMessage()); return false; }

        boolean refreshed = false;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                HttpRequest.Builder req = HttpRequest.newBuilder(batchEndpoint).timeout(Duration.ofSeconds(3))
                        .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(body));
                String token = bearerToken.get();
                if (token != null && !token.isBlank()) req.header("Authorization", "Bearer " + token);
                int status = httpClient.send(req.build(), HttpResponse.BodyHandlers.ofString()).statusCode();
                if (status >= 200 && status < 300) return true;
                if (status == 401 && tokenRefresher != null && !refreshed) {
                    refreshed = true;
                    String next = safeRefresh();
                    if (next != null && !next.isBlank()) { bearerToken.set(next); attempt--; continue; }
                }
                if ((status != 429 && status < 500) || attempt == maxAttempts) {
                    System.err.println("[daemon-archiver] archive failed status=" + status + " attempt=" + attempt + "/" + maxAttempts);
                    return false;
                }
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); return false; }
            catch (Exception e) {
                if (attempt == maxAttempts) { System.err.println("[daemon-archiver] archive failed: " + e.getMessage()); return false; }
            }
            if (retryBackoffMs > 0L) {
                try { Thread.sleep(retryBackoffMs * (1L << Math.min(attempt - 1, 4))); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
        }
        return false;
    }

    private String safeRefresh() {
        try { return tokenRefresher.get(); }
        catch (Exception e) { System.err.println("[daemon-archiver] token refresh failed: " + e.getMessage()); return null; }
    }

    @Override
    public void close() {
        flusher.shutdown();
        try { flusher.awaitTermination(3, TimeUnit.SECONDS); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        finally { flusher.shutdownNow(); }
        for (int i = 0; i < 20 && !queue.isEmpty() && flushBatch(); i++) {}
    }
}
