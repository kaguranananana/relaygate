package io.relaygate.daemon;

import com.sun.net.httpserver.HttpServer;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DaemonResilienceAndReconnectTest {

    @Test
    void archiverRefreshesTokenOn401AndRetriesWithoutDroppingBatch() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events/batch", exchange -> {
            calls.incrementAndGet();
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            int status = "Bearer fresh-token".equals(auth) ? 200 : 401;
            byte[] body = (status == 200 ? "{\"received\":1,\"inserted\":1}" : "{\"error\":\"expired\"}")
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            AtomicInteger refreshes = new AtomicInteger();
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            try (EventBatchArchiver archiver = new EventBatchArchiver(
                    baseUrl,
                    "expired-token",
                    () -> {
                        refreshes.incrementAndGet();
                        return "fresh-token";
                    },
                    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build(),
                    3,
                    10L,
                    false)) {
                archiver.enqueue("session:s-1", 10L, "m-1", "daemon:mac-01", Map.of("delta", "hi"), 1000L);
                assertTrue(archiver.flushBatch());
                assertEquals(1, refreshes.get());
                assertEquals(2, calls.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void archiverRetriesTransient5xxBeforeSucceeding() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api/v1/events/batch", exchange -> {
            int attempt = calls.incrementAndGet();
            int status = attempt < 3 ? 503 : 200;
            byte[] body = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            try (EventBatchArchiver archiver = new EventBatchArchiver(
                    baseUrl,
                    "valid-token",
                    null,
                    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build(),
                    3,
                    5L,
                    false)) {
                archiver.enqueue("session:s-2", 20L, "m-2", "daemon:mac-01", Map.of("delta", "retry"), 2000L);
                assertTrue(archiver.flushBatch());
                assertEquals(3, calls.get());
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void daemonTracksReconnectLastSeqSafelyAndDeduplicatesReplayedIds(@TempDir Path tempDir) {
        LocalAgentDaemon daemon = new LocalAgentDaemon(
                URI.create("ws://127.0.0.1:8090/ws"),
                "mac-test",
                null,
                null,
                "alice",
                null,
                "MacTest",
                tempDir.toFile(),
                tempDir.resolve("state"));

        // Initial connect must NOT request historical replay
        WSEnvelope initialSub = daemon.buildDaemonSubscribeEnvelope();
        assertNull(initialSub.getLastSeq());

        // First SUBSCRIBED establishes baseline cursor
        daemon.handleFrame(null, WSEnvelope.builder(WSFrameType.SUBSCRIBED)
                .channel("daemon:mac-test").seq(500L).build());
        assertEquals(500L, daemon.lastDaemonSeq());

        // Inbound DATA advances cursor
        daemon.handleFrame(null, WSEnvelope.builder(WSFrameType.DATA)
                .id("cmd-1").channel("daemon:mac-test").seq(620L).payload(Map.of("type", "noop")).build());
        assertEquals(620L, daemon.lastDaemonSeq());

        // Reconnect SUBSCRIBE must carry lastSeq=620
        WSEnvelope reconnectSub = daemon.buildDaemonSubscribeEnvelope();
        assertEquals(620L, reconnectSub.getLastSeq());

        // Reconnect SUBSCRIBED(latest=900) must NOT prematurely jump cursor before replayed DATA arrives
        daemon.handleFrame(null, WSEnvelope.builder(WSFrameType.SUBSCRIBED)
                .channel("daemon:mac-test").seq(900L).build());
        assertEquals(620L, daemon.lastDaemonSeq());

        // Replay DATA and real gateway CAUGHT_UP wire payload (seq=null, payload.toSeq=900) advance cursor accurately
        daemon.handleFrame(null, WSEnvelope.builder(WSFrameType.DATA)
                .id("cmd-2").channel("daemon:mac-test").seq(750L).payload(Map.of("type", "noop")).build());
        assertEquals(750L, daemon.lastDaemonSeq());

        daemon.handleFrame(null, WSEnvelope.builder(WSFrameType.CAUGHT_UP)
                .channel("daemon:mac-test")
                .payload(Map.of("fromSeq", 750L, "toSeq", 900L, "count", 1))
                .build());
        assertEquals(900L, daemon.lastDaemonSeq());

        // Duplicate messageId is suppressed cleanly
        assertFalse(daemon.markInboundSeen("cmd-1"));
        assertTrue(daemon.markInboundSeen("cmd-fresh"));
        assertFalse(daemon.markInboundSeen("cmd-fresh"));
    }
}
