package io.relaygate.gateway.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.netty.buffer.PooledByteBufAllocator;
import io.relaygate.gateway.kafka.PartitionOffsetWatermarkTracker;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Central Micrometer/Prometheus instrumentation for RelayGate hot-path latency, frame size buckets,
 * RingBuffer replay outcomes, two-hop Kafka timings, and Netty pooled Direct Memory usage.
 */
public class GatewayMetrics {

    private final Timer deliveryLatency;
    private final Timer hop1Latency;
    private final Timer hop2Latency;
    private final Timer hop1ConsumeWait;
    private final Timer hop1QueueWait;
    private final Timer hop1RouteLookup;
    private final Timer hop1SeqGen;
    private final Timer hop1ForwardWait;
    private final Timer hop2ConsumeWait;
    private final Timer hop2QueueWait;
    private final Timer broadcastConsumeWait;
    private final Timer broadcastLatency;
    private final Timer watermarkCommitDuration;
    private final Timer redisAppendLatency;
    private final Timer nettyWriteCompletion;
    private final DistributionSummary inboundFrameSize;
    private final DistributionSummary outboundFrameSize;
    private final Counter replayTotal;
    private final Counter replayFramesTotal;
    private final Counter replayCursorExpired;
    private final Counter deliveredFramesTotal;
    private final Counter noLocalSubscriberTotal;
    private final Counter hop1ConsumedTotal;
    private final Counter watermarkCommitsTotal;
    private final Counter watermarkCommitRecordsTotal;
    private final Counter watermarkSeekRetriesTotal;
    private final Counter inboundRateLimitedTotal;
    private final List<PartitionOffsetWatermarkTracker> watermarkTrackers = new CopyOnWriteArrayList<>();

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

        this.hop1ConsumeWait = buildStageTimer(registry, "relaygate.kafka.hop1.consume_wait",
                "Kafka Hop-1 broker record timestamp to consumer onMessage wait");
        this.hop1QueueWait = buildStageTimer(registry, "relaygate.kafka.hop1.queue_wait",
                "Kafka Hop-1 onMessage to routeAffinityExecutor start wait");
        this.hop1RouteLookup = buildStageTimer(registry, "relaygate.kafka.hop1.route_lookup",
                "Redis route lookup duration inside Hop-1");
        this.hop1SeqGen = buildStageTimer(registry, "relaygate.kafka.hop1.seq_gen",
                "Redis per-channel sequence generation duration inside Hop-1");
        this.hop1ForwardWait = buildStageTimer(registry, "relaygate.kafka.hop1.forward_wait",
                "Hop-1 Kafka instance-topic producer send completion wait");
        this.hop2ConsumeWait = buildStageTimer(registry, "relaygate.kafka.hop2.consume_wait",
                "Kafka Hop-2 broker record timestamp to consumer onMessage wait");
        this.hop2QueueWait = buildStageTimer(registry, "relaygate.kafka.hop2.queue_wait",
                "Kafka Hop-2 onMessage to deliveryAffinityExecutor start wait");
        this.broadcastConsumeWait = buildStageTimer(registry, "relaygate.kafka.broadcast.consume_wait",
                "Kafka broadcast broker record timestamp to consumer onMessage wait");
        this.broadcastLatency = buildStageTimer(registry, "relaygate.kafka.broadcast.latency",
                "Kafka broadcast (rg.bus -> RingBuffer -> Netty fan-out) processing latency");
        this.watermarkCommitDuration = Timer.builder("relaygate.kafka.watermark.commit.duration")
                .description("Duration of Kafka watermark batch commitSync calls")
                .serviceLevelObjectives(
                        Duration.ofNanos(200_000),
                        Duration.ofNanos(500_000),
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
        this.redisAppendLatency = buildStageTimer(registry, "relaygate.redis.ringbuffer.append",
                "Redis RingBuffer Lua append duration");
        this.nettyWriteCompletion = buildStageTimer(registry, "relaygate.netty.write_completion",
                "Netty writeAndFlush to ChannelFuture completion duration");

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
        this.watermarkCommitsTotal = Counter.builder("relaygate.kafka.watermark.commits")
                .description("Total Kafka watermark batch commitSync calls")
                .register(registry);
        this.watermarkCommitRecordsTotal = Counter.builder("relaygate.kafka.watermark.commit.records")
                .description("Total Kafka record offsets advanced by watermark commits")
                .register(registry);
        this.watermarkSeekRetriesTotal = Counter.builder("relaygate.kafka.watermark.seek_retries")
                .description("Total Kafka partition seek retries triggered by failed watermark heads")
                .register(registry);
        this.inboundRateLimitedTotal = Counter.builder("relaygate.inbound.rate_limited")
                .description("Total inbound WebSocket frames rejected by per-connection token bucket rate limiting")
                .register(registry);

        Gauge.builder("relaygate.kafka.watermark.inflight", watermarkTrackers, list -> {
                    long sum = 0L;
                    for (PartitionOffsetWatermarkTracker tracker : list) {
                        sum += tracker.totalInFlight();
                    }
                    return (double) sum;
                })
                .description("Total uncommitted in-flight Kafka offsets tracked by watermark trackers")
                .register(registry);

        Gauge.builder("relaygate.kafka.watermark.paused_partitions", watermarkTrackers, list -> {
                    int sum = 0;
                    for (PartitionOffsetWatermarkTracker tracker : list) {
                        sum += tracker.pausedPartitions();
                    }
                    return (double) sum;
                })
                .description("Total Kafka partitions currently paused by watermark backpressure")
                .register(registry);

        Gauge.builder("relaygate.netty.direct.memory.bytes",
                        PooledByteBufAllocator.DEFAULT.metric(),
                        m -> (double) m.usedDirectMemory())
                .description("Netty PooledByteBufAllocator used direct memory in bytes")
                .register(registry);
    }

    private static Timer buildStageTimer(MeterRegistry registry, String name, String description) {
        return Timer.builder(name)
                .description(description)
                .serviceLevelObjectives(
                        Duration.ofNanos(500_000),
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

    public void recordHop1ConsumeWaitMillis(long waitMs) {
        hop1ConsumeWait.record(Math.max(0L, waitMs), TimeUnit.MILLISECONDS);
    }

    public void recordHop1QueueWaitNanos(long waitNanos) {
        hop1QueueWait.record(Math.max(0L, waitNanos), TimeUnit.NANOSECONDS);
    }

    public void recordHop1RouteLookupNanos(long nanos) {
        hop1RouteLookup.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void recordHop1SeqGenNanos(long nanos) {
        hop1SeqGen.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void recordHop1ForwardWaitNanos(long nanos) {
        hop1ForwardWait.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void recordHop2ConsumeWaitMillis(long waitMs) {
        hop2ConsumeWait.record(Math.max(0L, waitMs), TimeUnit.MILLISECONDS);
    }

    public void recordHop2QueueWaitNanos(long waitNanos) {
        hop2QueueWait.record(Math.max(0L, waitNanos), TimeUnit.NANOSECONDS);
    }

    public void recordRedisAppendNanos(long nanos) {
        redisAppendLatency.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void recordNettyWriteCompletionNanos(long nanos) {
        nettyWriteCompletion.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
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

    public void recordBroadcastConsumeWaitMillis(long waitMs) {
        broadcastConsumeWait.record(Math.max(0L, waitMs), TimeUnit.MILLISECONDS);
    }

    public void recordBroadcastLatencyNanos(long nanos) {
        broadcastLatency.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void registerWatermarkTracker(PartitionOffsetWatermarkTracker tracker) {
        if (tracker != null) {
            watermarkTrackers.add(tracker);
        }
    }

    public void incrementWatermarkCommits() {
        watermarkCommitsTotal.increment();
    }

    public void incrementWatermarkCommitRecords(long count) {
        if (count > 0L) {
            watermarkCommitRecordsTotal.increment(count);
        }
    }

    public void recordWatermarkCommitDurationNanos(long nanos) {
        watermarkCommitDuration.record(Math.max(0L, nanos), TimeUnit.NANOSECONDS);
    }

    public void incrementWatermarkSeekRetries() {
        watermarkSeekRetriesTotal.increment();
    }

    public void incrementInboundRateLimited() {
        inboundRateLimitedTotal.increment();
    }
}
