package io.relaygate.gateway;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.LocalMessageBus;
import io.relaygate.gateway.core.MessageDeduplicator;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.NettyMessageDeliveryService;
import io.relaygate.gateway.netty.NettyWebSocketServer;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full-stack real TCP/WebSocket end-to-end test verifying:
 * 1) First-frame JWT authentication
 * 2) Daemon -> Mobile real-time streaming push
 * 3) Disconnect + reconnect with lastSeq RingBuffer replay + CAUGHT_UP
 * 4) Graceful shutdown broadcasting RECONNECT frame before closing
 */
class GatewayEndToEndTest {

    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();
    private ChannelAffinityExecutor affinityExecutor;
    private ChannelAffinityExecutor lifecycleExecutor;
    private NettyWebSocketServer server;
    private JwtTokenService jwtTokenService;
    private int port;

    @BeforeEach
    void setUp() {
        GatewayProperties props = new GatewayProperties();
        props.getWs().setPort(0); // ephemeral port
        props.getWs().setShutdownDrainMillis(150);
        props.getWs().setShutdownChannelCloseMillis(1000);
        props.getWs().setShutdownQuietPeriodMillis(50);
        props.getWs().setShutdownTimeoutMillis(2000);
        props.getAuth().setRequired(true);

        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        ConnectionRegistry connectionRegistry = new ConnectionRegistry();
        SubscriptionRegistry subscriptionRegistry = new SubscriptionRegistry();
        InMemoryRingBufferService ringBuffer = new InMemoryRingBufferService(100);
        AckTracker ackTracker = new AckTracker(Duration.ofSeconds(30), 3);
        jwtTokenService = new JwtTokenService(props.getAuth());

        NettyMessageDeliveryService deliveryService = new NettyMessageDeliveryService(connectionRegistry, codec, metrics);
        MessageRouter router = new MessageRouter(
                ringBuffer, subscriptionRegistry, deliveryService,
                new MessageDeduplicator(), new PerChannelSeqGenerator(), ackTracker, meters, metrics);
        affinityExecutor = new ChannelAffinityExecutor("e2e-delivery", 4, 256);
        lifecycleExecutor = new ChannelAffinityExecutor("e2e-lifecycle", 4, 256);
        LocalMessageBus bus = new LocalMessageBus(affinityExecutor, router);
        SubscriptionSessionService sessionService = new SubscriptionSessionService(
                connectionRegistry, subscriptionRegistry, ChannelRouteRegistry.noOp(),
                ringBuffer, ackTracker, ChannelAccessAuthorizer.allowAll(), metrics);

        server = new NettyWebSocketServer(
                props, connectionRegistry, sessionService, ringBuffer,
                ackTracker, bus, lifecycleExecutor, codec, jwtTokenService, metrics);
        server.start();
        port = server.boundPort();
    }

    @AfterEach
    void tearDown() {
        if (server != null && server.isRunning()) {
            server.stop();
        }
        if (lifecycleExecutor != null) {
            lifecycleExecutor.close();
        }
        if (affinityExecutor != null) {
            affinityExecutor.close();
        }
    }

    @Test
    void fullLifecycleAuthStreamReplayAndGracefulReconnect() throws Exception {
        String daemonToken = jwtTokenService.issueToken("alice", "daemon", "mac-01");
        String mobileToken = jwtTokenService.issueToken("alice", "client", "iphone-16");

        TestWsClient daemon = TestWsClient.connect("ws://127.0.0.1:" + port + "/ws?token=" + daemonToken, codec);
        TestWsClient mobile = TestWsClient.connect("ws://127.0.0.1:" + port + "/ws", codec);

        // 1) First-frame AUTH for mobile client
        mobile.send(WSEnvelope.builder(WSFrameType.AUTH)
                .payload(Map.of("token", mobileToken))
                .build());
        WSEnvelope authOk = mobile.awaitFrame(WSFrameType.AUTH_OK);
        assertThat(authOk.getFrameType()).isEqualTo(WSFrameType.AUTH_OK);

        // 2) Mobile subscribes to session:demo-1 and receives live chunk from daemon
        mobile.send(WSEnvelope.builder(WSFrameType.SUBSCRIBE).channel("session:demo-1").build());
        mobile.awaitFrame(WSFrameType.SUBSCRIBED);

        daemon.send(WSEnvelope.builder(WSFrameType.DATA)
                .id("chunk-1")
                .channel("session:demo-1")
                .payload(Map.of("delta", "Hello "))
                .build());

        WSEnvelope firstChunk = mobile.awaitFrame(WSFrameType.DATA);
        assertThat(firstChunk.getId()).isEqualTo("chunk-1");
        long lastSeenSeq = firstChunk.getSeq();
        assertThat(lastSeenSeq).isGreaterThan(0L);

        // 3) Mobile disconnects; daemon publishes 2 more chunks while mobile is offline
        mobile.close();
        Thread.sleep(80);

        daemon.send(WSEnvelope.builder(WSFrameType.DATA)
                .id("chunk-2")
                .channel("session:demo-1")
                .payload(Map.of("delta", "from "))
                .build());
        daemon.send(WSEnvelope.builder(WSFrameType.DATA)
                .id("chunk-3")
                .channel("session:demo-1")
                .payload(Map.of("delta", "RelayGate!"))
                .build());
        Thread.sleep(100);

        // 4) Mobile reconnects with lastSeq and receives chunk-2, chunk-3, then CAUGHT_UP
        TestWsClient mobileReconnected = TestWsClient.connect(
                "ws://127.0.0.1:" + port + "/ws?token=" + mobileToken, codec);
        mobileReconnected.send(WSEnvelope.builder(WSFrameType.SUBSCRIBE)
                .channel("session:demo-1")
                .lastSeq(lastSeenSeq)
                .build());

        mobileReconnected.awaitFrame(WSFrameType.SUBSCRIBED);
        WSEnvelope replayed2 = mobileReconnected.awaitFrame(WSFrameType.DATA);
        WSEnvelope replayed3 = mobileReconnected.awaitFrame(WSFrameType.DATA);
        WSEnvelope caughtUp = mobileReconnected.awaitFrame(WSFrameType.CAUGHT_UP);

        assertThat(replayed2.getId()).isEqualTo("chunk-2");
        assertThat(replayed3.getId()).isEqualTo("chunk-3");
        assertThat(replayed3.getSeq()).isGreaterThan(replayed2.getSeq());
        assertThat(caughtUp.getChannel()).isEqualTo("session:demo-1");

        // 5) Server graceful shutdown broadcasts RECONNECT frame before closing
        CompletableFuture<Void> stopFuture = CompletableFuture.runAsync(() -> server.stop());
        WSEnvelope reconnectFrame = mobileReconnected.awaitFrame(WSFrameType.RECONNECT);
        assertThat(reconnectFrame.getFrameType()).isEqualTo(WSFrameType.RECONNECT);
        stopFuture.get(5, TimeUnit.SECONDS);

        daemon.close();
        mobileReconnected.close();
    }

    private static final class TestWsClient {
        private final WebSocket ws;
        private final WSEnvelopeCodec codec;
        private final BlockingQueue<WSEnvelope> inbound;

        private TestWsClient(WebSocket ws, WSEnvelopeCodec codec, BlockingQueue<WSEnvelope> inbound) {
            this.ws = ws;
            this.codec = codec;
            this.inbound = inbound;
        }

        static TestWsClient connect(String url, WSEnvelopeCodec codec) {
            BlockingQueue<WSEnvelope> queue = new LinkedBlockingQueue<>();
            StringBuilder buffer = new StringBuilder();
            WebSocket ws = HttpClient.newHttpClient()
                    .newWebSocketBuilder()
                    .buildAsync(URI.create(url), new WebSocket.Listener() {
                        @Override
                        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                            buffer.append(data);
                            if (last) {
                                queue.offer(codec.decode(buffer.toString()));
                                buffer.setLength(0);
                            }
                            webSocket.request(1);
                            return null;
                        }
                    })
                    .join();
            return new TestWsClient(ws, codec, queue);
        }

        void send(WSEnvelope envelope) {
            ws.sendText(codec.encode(envelope), true).join();
        }

        WSEnvelope awaitFrame(WSFrameType expectedType) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (System.nanoTime() < deadline) {
                WSEnvelope env = inbound.poll(200, TimeUnit.MILLISECONDS);
                if (env != null && env.getFrameType() == expectedType) {
                    return env;
                }
            }
            throw new AssertionError("Timed out waiting for frameType=" + expectedType);
        }

        void close() {
            try {
                ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").join();
            } catch (Exception ignored) {
            }
        }
    }
}
