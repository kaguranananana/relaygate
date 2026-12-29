package io.relaygate.gateway.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.relaygate.gateway.auth.ChannelAccessAuthorizer;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.MessageDeduplicator;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.core.SubscriptionSessionService;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.NettyMessageDeliveryService;
import io.relaygate.gateway.routing.ChannelRouteRegistry;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.GatewayTransportException;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies M3 Prometheus observability meters: delivery latency histogram, hop1/hop2 latency timers,
 * inbound/outbound frame size summaries, replay/cursor_expired counters, and Netty direct memory gauge.
 */
class GatewayMetricsTest {

    @Test
    void recordsDeliveryLatencyFrameSizesReplayAndCursorExpiredMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        WSEnvelopeCodec codec = new WSEnvelopeCodec();

        ConnectionRegistry connections = new ConnectionRegistry();
        EmbeddedChannel subChannel = new EmbeddedChannel();
        connections.register("conn-sub", subChannel);

        SubscriptionRegistry subscriptions = new SubscriptionRegistry();
        ChannelName ch = ChannelName.parse("session:metrics-1");
        subscriptions.subscribe("conn-sub", ch.value());

        InMemoryRingBufferService ringBuffer = new InMemoryRingBufferService(2);
        NettyMessageDeliveryService deliveryService = new NettyMessageDeliveryService(connections, codec, metrics);
        MessageRouter router = new MessageRouter(
                ringBuffer, subscriptions, deliveryService,
                new MessageDeduplicator(), new PerChannelSeqGenerator(),
                new AckTracker(Duration.ofSeconds(30), 3), registry, metrics);

        // 1) Deliver a frame with local subscriber -> delivery latency + outbound frame size + delivered frames
        router.route(WSEnvelope.builder(WSFrameType.DATA)
                .id("m-1")
                .channel(ch)
                .serverTimestamp(System.currentTimeMillis() - 5)
                .payload(Map.of("delta", "hello-metrics"))
                .build());

        assertThat(registry.timer("relaygate.delivery.latency").count()).isEqualTo(1L);
        assertThat(registry.counter("relaygate.delivery.frames.total").count()).isEqualTo(1.0);
        assertThat(registry.find("relaygate.frame.size.bytes").tag("direction", "outbound").summary().count())
                .isEqualTo(1L);
        assertThat(registry.find("relaygate.frame.size.bytes").tag("direction", "outbound").summary().totalAmount())
                .isGreaterThan(30.0);

        // 2) Route on unsubscribed channel -> increments no_local_subscriber
        router.route(WSEnvelope.builder(WSFrameType.DATA)
                .id("m-unsub")
                .channel("session:nobody-here")
                .payload("ignored")
                .build());
        assertThat(registry.counter("relaygate.route.no_local_subscriber").count()).isEqualTo(1.0);

        // 3) Replay & cursor_expired counters via SubscriptionSessionService
        SubscriptionSessionService sessionService = new SubscriptionSessionService(
                connections, subscriptions, ChannelRouteRegistry.noOp(),
                ringBuffer, new AckTracker(Duration.ofSeconds(30), 3),
                ChannelAccessAuthorizer.allowAll(), metrics);

        ChannelName replayCh = ChannelName.parse("session:replay-m");
        ringBuffer.append(replayCh, new RingBufferRecord(replayCh.value(), 1L, "r-1", "a", 1L, false, "d"));
        ringBuffer.append(replayCh, new RingBufferRecord(replayCh.value(), 2L, "r-2", "b", 2L, false, "d"));
        ringBuffer.append(replayCh, new RingBufferRecord(replayCh.value(), 3L, "r-3", "c", 3L, false, "d"));
        // RingBuffer capacity is 2 -> seq 2 and 3 remain

        List<WSEnvelope> replayed = sessionService.buildReplayFrames(replayCh, 2L);
        assertThat(replayed).hasSize(2); // seq=3 DATA + CAUGHT_UP
        assertThat(registry.counter("relaygate.replay.total").count()).isEqualTo(1.0);
        assertThat(registry.counter("relaygate.replay.frames.total").count()).isEqualTo(1.0);
        assertThat(registry.counter("relaygate.replay.cursor_expired").count()).isEqualTo(0.0);

        assertThatThrownBy(() -> sessionService.buildReplayFrames(replayCh, 1L))
                .isInstanceOf(GatewayTransportException.class);
        assertThat(registry.counter("relaygate.replay.total").count()).isEqualTo(2.0);
        assertThat(registry.counter("relaygate.replay.cursor_expired").count()).isEqualTo(1.0);

        // 4) Hop-1 / Hop-2 stage breakdown timers & Netty direct memory gauge registered
        metrics.recordHop1LatencyNanos(1_500_000L);
        metrics.recordHop1ConsumeWaitMillis(12L);
        metrics.recordHop1QueueWaitNanos(400_000L);
        metrics.recordHop1RouteLookupNanos(300_000L);
        metrics.recordHop1SeqGenNanos(250_000L);
        metrics.recordHop1ForwardWaitNanos(900_000L);
        metrics.recordHop2LatencyNanos(2_000_000L);
        metrics.recordHop2ConsumeWaitMillis(8L);
        metrics.recordHop2QueueWaitNanos(350_000L);
        metrics.recordRedisAppendNanos(500_000L);
        metrics.recordInboundFrameSize(512);
        assertThat(registry.timer("relaygate.kafka.hop1.latency").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop1.consume_wait").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop1.queue_wait").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop1.route_lookup").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop1.seq_gen").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop1.forward_wait").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop2.latency").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop2.consume_wait").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.kafka.hop2.queue_wait").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.redis.ringbuffer.append").count()).isEqualTo(1L);
        assertThat(registry.timer("relaygate.netty.write_completion").count()).isEqualTo(1L);
        assertThat(registry.find("relaygate.frame.size.bytes").tag("direction", "inbound").summary().count())
                .isEqualTo(1L);
        assertThat(registry.find("relaygate.netty.direct.memory.bytes").gauge()).isNotNull();

        subChannel.finishAndReleaseAll();
    }
}
