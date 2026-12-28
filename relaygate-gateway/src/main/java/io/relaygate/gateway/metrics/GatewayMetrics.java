package io.relaygate.gateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.netty.buffer.PooledByteBufAllocator;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Central Micrometer/Prometheus instrumentation for RelayGate hot-path latency, frame size buckets,
 * RingBuffer replay outcomes, two-hop Kafka timings, and Netty pooled Direct Memory usage.
 */
public class GatewayMetrics {

    private final Timer deliveryLatency;
    private final Timer hop1Latency;
    private final Timer hop2Latency;
    private final DistributionSummary inboundFrameSize;
    private final DistributionSummary outboundFrameSize;
    private final Counter replayTotal;
    private final Counter replayFramesTotal;
    private final Counter replayCursorExpired;
    private final Counter deliveredFramesTotal;
    private final Counter noLocalSubscriberTotal;
    private final Counter hop1ConsumedTotal;

    public GatewayMetrics(MeterRegistry registry) {
        this.deliveryLatency = Timer.builder("relaygate.delivery.latency")
                .description("Gateway ingress to Netty outbound delivery latency (E2E / TTFT)")
                .serviceLevelObjectives(
                        Duration.ofMillis(1),
                        Duration.ofMillis(2),
                        Duration.ofMillis(5),
                        Duration.ofMillis(10),
                        Duration.ofMillis(25),
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1))
                .register(registry);

        this.hop1Latency = Timer.builder("relaygate.kafka.hop1.latency")
                .description("Kafka Hop-1 (rg.bus -> route lookup -> rg.inst.* forward) processing latency")
                .serviceLevelObjectives(
                        Duration.ofNanos(500_000),
                        Duration.ofMillis(1),
                        Duration.ofMillis(2),
                        Duration.ofMillis(5),
                        Duration.ofMillis(10),
                        Duration.ofMillis(25),
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250))
                .register(registry);

        this.hop2Latency = Timer.builder("relaygate.kafka.hop2.latency")
                .description("Kafka Hop-2 (rg.inst.* -> RingBuffer -> Netty fan-out) processing latency")
                .serviceLevelObjectives(
                        Duration.ofNanos(500_000),
                        Duration.ofMillis(1),
                        Duration.ofMillis(2),
                        Duration.ofMillis(5),
                        Duration.ofMillis(10),
                        Duration.ofMillis(25),
                        Duration.ofMillis(50),
                        Duration.ofMillis(100),
                        Duration.ofMillis(250))
                .register(registry);

        this.inboundFrameSize = buildFrameSizeSummary(registry, "inbound");
        this.outboundFrameSize = buildFrameSizeSummary(registry, "outbound");

        this.replayTotal = Counter.builder("relaygate.replay.total")
                .description("Total RingBuffer replay requests handled")
                .register(registry);
        this.replayFramesTotal = Counter.builder("relaygate.replay.frames.total")
                .description("Total DATA frames replayed from RingBuffer")
                .register(registry);
        this.replayCursorExpired = Counter.builder("relaygate.replay.cursor_expired")
                .description("Total replay requests rejected with cursor_expired (cold replay fallback)")
                .register(registry);
        this.deliveredFramesTotal = Counter.builder("relaygate.delivery.frames.total")
                .description("Total DATA frames accepted for outbound Netty write to local subscribers")
                .register(registry);
        this.noLocalSubscriberTotal = Counter.builder("relaygate.route.no_local_subscriber")
                .description("Total routed DATA envelopes with zero local subscribers on this gateway node")
                .register(registry);
        this.hop1ConsumedTotal = Counter.builder("relaygate.kafka.hop1.consumed")
                .description("Total envelopes consumed by Hop-1 router from rg.bus")
                .register(registry);

        Gauge.builder("relaygate.netty.direct.memory.bytes",
                        PooledByteBufAllocator.DEFAULT.metric(),
                        m -> (double) m.usedDirectMemory())
                .description("Netty PooledByteBufAllocator used direct memory in bytes")
                .register(registry);
    }

    private static DistributionSummary buildFrameSizeSummary(MeterRegistry registry, String direction) {
        return DistributionSummary.builder("relaygate.frame.size.bytes")
                .description("WebSocket text frame payload size in UTF-8 bytes")
                .baseUnit("bytes")
                .tag("direction", direction)
                .serviceLevelObjectives(64, 256, 1024, 4096, 16384, 65536, 262144)
                .register(registry);
    }

    public void recordDeliveryLatencyMillis(long latencyMs) {
        deliveryLatency.record(Math.max(0L, latencyMs), TimeUnit.MILLISECONDS);
    }

    public void recordHop1LatencyNanos(long latencyNanos) {
        hop1Latency.record(Math.max(0L, latencyNanos), TimeUnit.NANOSECONDS);
    }

    public void recordHop2LatencyNanos(long latencyNanos) {
        hop2Latency.record(Math.max(0L, latencyNanos), TimeUnit.NANOSECONDS);
    }

    public void recordInboundFrameSize(int bytes) {
        if (bytes >= 0) {
            inboundFrameSize.record(bytes);
        }
    }

    public void recordOutboundFrameSize(int bytes) {
        if (bytes >= 0) {
            outboundFrameSize.record(bytes);
        }
    }

    public void incrementReplayTotal() {
        replayTotal.increment();
    }

    public void incrementReplayFrames(int count) {
        if (count > 0) {
            replayFramesTotal.increment(count);
        }
    }

    public void incrementReplayCursorExpired() {
        replayCursorExpired.increment();
    }

    public void incrementDeliveredFrames(int count) {
        if (count > 0) {
            deliveredFramesTotal.increment(count);
        }
    }

    public void incrementNoLocalSubscriber() {
        noLocalSubscriberTotal.increment();
    }

    public void incrementHop1Consumed() {
        hop1ConsumedTotal.increment();
    }
}
