package io.relaygate.gateway;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.codec.http.DefaultHttpHeaders;
import io.netty.handler.codec.http.websocketx.TextWebSocketFrame;
import io.netty.handler.codec.http.websocketx.WebSocketServerProtocolHandler;
import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.auth.JwtTokenService;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.config.GatewayProperties;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageDeliveryService;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.http.GatewayHttpController;
import io.relaygate.gateway.kafka.KafkaMessageBus;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.GatewayWebSocketFrameHandler;
import io.relaygate.gateway.routing.ChannelInstanceRoutingService;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.gateway.routing.InMemoryRoutingRedisStore;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class GatewayHardeningTest {

    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();

    @Test
    void publishFailureReturnsErrorFrameAndAckRequiredReturnsPublishAck() throws Exception {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        try (ChannelAffinityExecutor lifecycle = new ChannelAffinityExecutor("test-fb", 2, 32)) {
            SubscriptionSessionService sessionService = new SubscriptionSessionService(
                    new ConnectionRegistry(), new SubscriptionRegistry(), ChannelRouteRegistry.noOp(),
                    new InMemoryRingBufferService(100), new AckTracker(Duration.ofSeconds(30), 3),
                    ChannelAccessAuthorizer.allowAll(), metrics);
            GatewayWebSocketFrameHandler handler = new GatewayWebSocketFrameHandler(
                    new ConnectionRegistry(), sessionService, new AckTracker(Duration.ofSeconds(30), 3),
                    env -> {
                        if ("fail-saturated".equals(env.getId())) {
                            return CompletableFuture.failedFuture(new RejectedExecutionException("queue full"));
                        }
                        if ("fail-broker".equals(env.getId())) {
                            return CompletableFuture.failedFuture(new RuntimeException("broker unreachable"));
                        }
                        return CompletableFuture.completedFuture(null);
                    },
                    lifecycle, codec, new JwtTokenService(new GatewayProperties.Auth()), metrics, false, 2);

            EmbeddedChannel ch = new EmbeddedChannel(handler);
            ch.pipeline().fireUserEventTriggered(new WebSocketServerProtocolHandler.HandshakeComplete(
                    "/ws", new DefaultHttpHeaders(), null));

            // 1) ackRequired=true succeeds -> returns ACK correlated by ackId
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("ok-ack-1").channel("session:s-1").ackRequired(true).payload("hello").build())));
            TextWebSocketFrame ackFrame = ch.readOutbound();
            assertThat(ackFrame).isNotNull();
            WSEnvelope ackEnv = codec.decode(ackFrame.text());
            ackFrame.release();
            assertThat(ackEnv.getFrameType()).isEqualTo(WSFrameType.ACK);
            assertThat(ackEnv.getAckId()).isEqualTo("ok-ack-1");

            // 2) Saturated publish queue -> returns RATE_LIMITED error correlated by ackId
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("fail-saturated").channel("session:s-1").payload("x").build())));
            TextWebSocketFrame rlFrame = ch.readOutbound();
            assertThat(rlFrame).isNotNull();
            WSEnvelope rlEnv = codec.decode(rlFrame.text());
            rlFrame.release();
            assertThat(rlEnv.getFrameType()).isEqualTo(WSFrameType.ERROR);
            assertThat(rlEnv.getAckId()).isEqualTo("fail-saturated");
            assertThat(((Map<?, ?>) rlEnv.getPayload()).get("code")).isEqualTo("rate_limited");

            // 3) Broker failure -> returns INTERNAL_ERROR correlated by ackId
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("fail-broker").channel("session:s-1").payload("y").build())));
            TextWebSocketFrame errFrame = ch.readOutbound();
            assertThat(errFrame).isNotNull();
            WSEnvelope errEnv = codec.decode(errFrame.text());
            errFrame.release();
            assertThat(errEnv.getFrameType()).isEqualTo(WSFrameType.ERROR);
            assertThat(errEnv.getAckId()).isEqualTo("fail-broker");
            assertThat(((Map<?, ?>) errEnv.getPayload()).get("code")).isEqualTo("internal_error");

            ch.finishAndReleaseAll();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void kafkaMessageBusIsolatesBlockingProducerOffCallerThreadAndDefersSeqToHop1() throws Exception {
        List<String> sentJsons = new CopyOnWriteArrayList<>();
        CountDownLatch slowSendStarted = new CountDownLatch(1);
        CountDownLatch releaseSlowSend = new CountDownLatch(1);

        ProducerFactory<String, String> dummyFactory = () -> null;
        KafkaTemplate<String, String> blockingTemplate = new KafkaTemplate<>(dummyFactory) {
            @Override
            public CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> send(
                    String topic, String key, String data) {
                slowSendStarted.countDown();
                try {
                    releaseSlowSend.await(3, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                sentJsons.add(data);
                return CompletableFuture.completedFuture(null);
            }
        };

        try (ChannelAffinityExecutor publishExec = new ChannelAffinityExecutor("test-pub", 2, 16)) {
            KafkaMessageBus bus = new KafkaMessageBus(
                    blockingTemplate, codec, "rg.bus", publishExec, new SimpleMeterRegistry());

            long t0 = System.nanoTime();
            CompletableFuture<Void> f1 = bus.publish(WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-1").channel("session:iso-1").payload("first").build());
            CompletableFuture<Void> f2 = bus.publish(WSEnvelope.builder(WSFrameType.DATA)
                    .id("m-2").channel("session:iso-1").payload("second").build());
            long callerElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);

            // Caller (Netty EventLoop) returns immediately while producer thread is blocked!
            assertThat(callerElapsedMs).isLessThan(100L);
            assertThat(slowSendStarted.await(2, TimeUnit.SECONDS)).isTrue();
            assertThat(f1.isDone()).isFalse();

            releaseSlowSend.countDown();
            f1.get(3, TimeUnit.SECONDS);
            f2.get(3, TimeUnit.SECONDS);

            assertThat(sentJsons).hasSize(2);
            WSEnvelope e1 = codec.decode(sentJsons.get(0));
            WSEnvelope e2 = codec.decode(sentJsons.get(1));
            assertThat(e1.getId()).isEqualTo("m-1");
            assertThat(e2.getId()).isEqualTo("m-2");
            // Authoritative seq must remain null until Hop-1 single-partition serialization
            assertThat(e1.getSeq()).isNull();
            assertThat(e2.getSeq()).isNull();
        }
    }

    @Test
    void httpPublishPropagatesBusSaturationAndBrokerFailureInsteadOfReturning202() {
        GatewayProperties props = new GatewayProperties();
        GatewayHttpController saturatedController = new GatewayHttpController(
                props,
                env -> CompletableFuture.failedFuture(new RejectedExecutionException("saturated")),
                new JwtTokenService(props.getAuth()),
                new ConnectionRegistry(),
                new SubscriptionRegistry(),
                new InMemoryRingBufferService(10),
                null);

        assertThatThrownBy(() -> saturatedController.publish(
                new GatewayHttpController.PublishHttpRequest("h-1", "session:s-http", false, true, "hi")))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.TOO_MANY_REQUESTS);

        GatewayHttpController brokerDownController = new GatewayHttpController(
                props,
                env -> CompletableFuture.failedFuture(new RuntimeException("kafka down")),
                new JwtTokenService(props.getAuth()),
                new ConnectionRegistry(),
                new SubscriptionRegistry(),
                new InMemoryRingBufferService(10),
                null);

        assertThatThrownBy(() -> brokerDownController.publish(
                new GatewayHttpController.PublishHttpRequest("h-2", "session:s-http", false, true, "hi")))
                .isInstanceOf(ResponseStatusException.class)
                .extracting(e -> ((ResponseStatusException) e).getStatusCode())
                .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
    }

    @Test
    void inboundRateLimiterRejectsBurstAndExemptsPing() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(meters);
        try (ChannelAffinityExecutor lifecycle = new ChannelAffinityExecutor("test-rl", 2, 32)) {
            SubscriptionSessionService sessionService = new SubscriptionSessionService(
                    new ConnectionRegistry(), new SubscriptionRegistry(), ChannelRouteRegistry.noOp(),
                    new InMemoryRingBufferService(100), new AckTracker(Duration.ofSeconds(30), 3),
                    ChannelAccessAuthorizer.allowAll(), metrics);
            AtomicInteger published = new AtomicInteger();
            GatewayWebSocketFrameHandler handler = new GatewayWebSocketFrameHandler(
                    new ConnectionRegistry(), sessionService, new AckTracker(Duration.ofSeconds(30), 3),
                    env -> {
                        published.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    },
                    lifecycle, codec, new JwtTokenService(new GatewayProperties.Auth()), metrics, false, 2,
                    1.0, 2); // burst=2, refill=1/s

            EmbeddedChannel ch = new EmbeddedChannel(handler);
            ch.pipeline().fireUserEventTriggered(new WebSocketServerProtocolHandler.HandshakeComplete(
                    "/ws", new DefaultHttpHeaders(), null));

            // 2 DATA frames fit within burst
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("d-1").channel("session:rl-1").payload("a").build())));
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("d-2").channel("session:rl-1").payload("b").build())));
            assertThat(published.get()).isEqualTo(2);

            // 3rd immediate DATA frame is rate-limited
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.DATA)
                    .id("d-3").channel("session:rl-1").payload("c").build())));
            assertThat(published.get()).isEqualTo(2);
            TextWebSocketFrame errFrame = ch.readOutbound();
            assertThat(errFrame).isNotNull();
            WSEnvelope errEnv = codec.decode(errFrame.text());
            errFrame.release();
            assertThat(errEnv.getFrameType()).isEqualTo(WSFrameType.ERROR);
            assertThat(((Map<?, ?>) errEnv.getPayload()).get("code")).isEqualTo("rate_limited");
            assertThat(meters.counter("relaygate.inbound.rate_limited").count()).isEqualTo(1.0);

            // PING remains exempt so connection keepalive is never starved
            ch.writeInbound(new TextWebSocketFrame(codec.encode(WSEnvelope.builder(WSFrameType.PING).build())));
            TextWebSocketFrame pongFrame = ch.readOutbound();
            assertThat(pongFrame).isNotNull();
            assertThat(codec.decode(pongFrame.text()).getFrameType()).isEqualTo(WSFrameType.PONG);
            pongFrame.release();

            ch.finishAndReleaseAll();
        }
    }

    @Test
    void ackTrackerHashedWheelRetriesAutomaticallyCancelsOnAckAndEnforcesCap() throws Exception {
        AtomicInteger retryCalls = new AtomicInteger();
        CountDownLatch twoRetries = new CountDownLatch(2);
        MessageDeliveryService delivery = (env, targets) -> {
            if ("cmd-retry".equals(env.getId())) {
                retryCalls.incrementAndGet();
                twoRetries.countDown();
            }
            return targets.size();
        };

        try (AckTracker tracker = new AckTracker(Duration.ofMillis(35), 2, 2, delivery, 10L)) {
            WSEnvelope retryEnv = WSEnvelope.builder(WSFrameType.DATA)
                    .id("cmd-retry").channel("daemon:m1").ackRequired(true).payload("go").build();
            WSEnvelope ackedEnv = WSEnvelope.builder(WSFrameType.DATA)
                    .id("cmd-acked").channel("daemon:m1").ackRequired(true).payload("ok").build();
            WSEnvelope overflowEnv = WSEnvelope.builder(WSFrameType.DATA)
                    .id("cmd-overflow").channel("daemon:m1").ackRequired(true).payload("drop").build();

            assertThat(tracker.track("conn-1", retryEnv)).isTrue();
            assertThat(tracker.track("conn-1", ackedEnv)).isTrue();
            // Cap=2 reached -> 3rd concurrent item rejected cleanly
            assertThat(tracker.track("conn-1", overflowEnv)).isFalse();
            assertThat(tracker.overflowDroppedTotal()).isEqualTo(1L);

            // Ack second item immediately -> wheel timeout cancelled
            assertThat(tracker.acknowledge("cmd-acked", "conn-1")).isTrue();

            // Wait for HashedWheelTimer to execute 2 retries + give-up automatically
            assertThat(twoRetries.await(2, TimeUnit.SECONDS)).isTrue();
            long deadline = System.currentTimeMillis() + 2_000L;
            while (tracker.pendingCount() > 0 && System.currentTimeMillis() < deadline) {
                Thread.sleep(15);
            }
            assertThat(tracker.pendingCount()).isZero();
            assertThat(retryCalls.get()).isEqualTo(2);
            assertThat(tracker.wheelGivenUpTotal()).isEqualTo(1L);
        }
    }

    @Test
    void staleRoutePoolSweepCleansPermanentlyDeadNodeWithoutTouchingLiveNode() {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0", "rg.inst.1"));

        try (TopicSlotClaimer liveNode = new TopicSlotClaimer(store, config, "gw-0", true);
             TopicSlotClaimer doomedNode = new TopicSlotClaimer(store, config, "gw-1", true)) {
            liveNode.claim();
            doomedNode.claim();

            ChannelInstanceRoutingService routing0 = new ChannelInstanceRoutingService(store, liveNode, "rg:route:");
            ChannelInstanceRoutingService routing1 = new ChannelInstanceRoutingService(store, doomedNode, "rg:route:");

            ChannelName shared = ChannelName.parse("session:shared-1");
            ChannelName deadOnly = ChannelName.parse("session:dead-only");
            routing0.register("c-live", shared);
            routing1.register("c-dead-1", shared);
            routing1.register("c-dead-2", deadOnly);

            // Simulate gw-1 SIGKILL: advance 20s, gw-0 renews its lease, advance another 20s -> gw-1 TTL expires with no replacement
            store.advanceClockMillis(20_000L);
            assertThat(store.renewSlotIfOwner("rg:slot:rg.inst.0", "gw-0", config.getSlotLeaseMillis())).isTrue();
            store.advanceClockMillis(20_000L);

            int pruned = routing0.sweepStaleRoutesAcrossPool();
            assertThat(pruned).isEqualTo(2);
            assertThat(routing0.resolveTopics(shared)).containsExactly("rg.inst.0");
            assertThat(routing0.resolveTopics(deadOnly)).isEmpty();
            assertThat(store.smembers("rg:route:topic-channels:rg.inst.1")).isEmpty();

            // Normal deregister on live node also cleans up topic-channels set when last member leaves
            routing0.deregister("c-live", shared);
            assertThat(routing0.resolveTopics(shared)).isEmpty();
            assertThat(store.smembers("rg:route:topic-channels:rg.inst.0")).isEmpty();
        }
    }
}
