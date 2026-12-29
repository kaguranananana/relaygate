package io.relaygate.gateway.auth;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.config.ControlPlaneProperties;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.GatewayWebSocketFrameHandler;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for:
 * 1) Control Plane 5xx/transient error must fail-closed WITHOUT negative-caching DENY.
 * 2) Cold-cache consecutive DATA frames must preserve strict FIFO order on the same connection.
 */
class AclAuthorizerAndOrderingTest {

    @Test
    void transientControlPlane5xxDoesNotPoisonAclCache() throws Exception {
        AtomicInteger statusToReturn = new AtomicInteger(503);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/internal/v1/acl/check", exchange -> {
            int code = statusToReturn.get();
            byte[] body = (code == 200 ? "{\"allowed\":true}" : "{\"error\":\"down\"}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(code, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        try {
            ControlPlaneProperties props = new ControlPlaneProperties();
            props.setAclEnforced(true);
            props.setBaseUrl("http://127.0.0.1:" + server.getAddress().getPort());
            props.setAclCacheTtlSeconds(60);

            RedisBackedChannelAccessAuthorizer authorizer = new RedisBackedChannelAccessAuthorizer(
                    null, props, new ObjectMapper());
            ChannelName ch = ChannelName.parse("session:flaky");

            // First call hits 503 -> must fail-closed, NOT poison cache
            assertThatThrownBy(() -> authorizer.assertAllowed("alice", "client", ch))
                    .isInstanceOf(GatewayTransportException.class);
            assertThat(authorizer.checkLocalCache("alice", "client", ch))
                    .isEqualTo(ChannelAccessAuthorizer.LocalDecision.CACHE_MISS);

            // Control plane recovers immediately -> next call succeeds (not blocked for 60s!)
            statusToReturn.set(200);
            authorizer.assertAllowed("alice", "client", ch);
            assertThat(authorizer.checkLocalCache("alice", "client", ch))
                    .isEqualTo(ChannelAccessAuthorizer.LocalDecision.ALLOWED);
        } finally {
            server.stop(0);
        }
    }

    @Test
    void coldCacheConsecutiveDataFramesPreserveStrictFifoOrder() throws Exception {
        WSEnvelopeCodec codec = new WSEnvelopeCodec();
        CountDownLatch slowAclStarted = new CountDownLatch(1);
        CountDownLatch releaseSlowAcl = new CountDownLatch(1);
        AtomicInteger localCalls = new AtomicInteger(0);

        ChannelAccessAuthorizer slowColdAuthorizer = new ChannelAccessAuthorizer() {
            private volatile boolean warmed = false;

            @Override
            public LocalDecision checkLocalCache(String userId, String role, ChannelName channel) {
                localCalls.incrementAndGet();
                return warmed ? LocalDecision.ALLOWED : LocalDecision.CACHE_MISS;
            }

            @Override
            public void assertAllowed(String userId, String role, ChannelName channel) {
                if (!warmed) {
                    warmed = true; // Warm cache BEFORE publish completes (classic race window)
                    slowAclStarted.countDown();
                    try {
                        releaseSlowAcl.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        };

        List<String> publishedOrder = new CopyOnWriteArrayList<>();
        CountDownLatch bothPublished = new CountDownLatch(2);

        try (ChannelAffinityExecutor lifecycleExec = new ChannelAffinityExecutor("test-order", 2, 64)) {
            GatewayMetrics metrics = new GatewayMetrics(new SimpleMeterRegistry());
            SubscriptionSessionService sessionService = new SubscriptionSessionService(
                    new ConnectionRegistry(), new SubscriptionRegistry(), ChannelRouteRegistry.noOp(),
                    new InMemoryRingBufferService(100), new AckTracker(Duration.ofSeconds(30), 3),
                    slowColdAuthorizer, metrics);
            GatewayProperties.Auth authCfg = new GatewayProperties.Auth();
            GatewayWebSocketFrameHandler handler = new GatewayWebSocketFrameHandler(
                    new ConnectionRegistry(), sessionService, new AckTracker(Duration.ofSeconds(30), 3),
                    env -> {
                        publishedOrder.add(env.getId());
                        bothPublished.countDown();
                        return CompletableFuture.completedFuture(null);
                    },
                    lifecycleExec, codec, new JwtTokenService(authCfg), metrics, false, 2);

            EmbeddedChannel ch = new EmbeddedChannel(handler);
            ch.pipeline().fireUserEventTriggered(new WebSocketServerProtocolHandler.HandshakeComplete(
                    "/ws", new DefaultHttpHeaders(), null));

            // Frame 1 hits cold cache -> warms cache on lifecycleExec, pauses before publish
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("frame-1").channel("session:order-1").payload("first").build())));
            assertThat(slowAclStarted.await(3, TimeUnit.SECONDS)).isTrue();

            // Frame 2 arrives while cache is ALREADY warm, but Frame 1 hasn't published yet!
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("frame-2").channel("session:order-1").payload("second").build())));

            releaseSlowAcl.countDown();
            assertThat(bothPublished.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(publishedOrder).containsExactly("frame-1", "frame-2");
            ch.finishAndReleaseAll();
        }
    }
}
