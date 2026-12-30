package io.relaygate.gateway.metrics;

import io.micrometer.core.instrument.*;
import io.netty.buffer.PooledByteBufAllocator;
import io.relaygate.gateway.kafka.PartitionOffsetWatermarkTracker;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/** Central Micrometer/Prometheus instrumentation for RelayGate hot-path latency, replay, Kafka, and Direct Memory. */
public class GatewayMetrics {

    private static final Duration[] DELIVERY_SLOS = {
            Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(5), Duration.ofMillis(10),
            Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250),
            Duration.ofMillis(500), Duration.ofSeconds(1)
    };
    private static final Duration[] HOP_SLOS = {
            Duration.ofNanos(500_000), Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(5),
            Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100), Duration.ofMillis(250)
    };
    private static final Duration[] STAGE_SLOS = {
            Duration.ofNanos(500_000), Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(5),
            Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50), Duration.ofMillis(100),
            Duration.ofMillis(250), Duration.ofMillis(500), Duration.ofSeconds(1)
    };
    private static final Duration[] COMMIT_SLOS = {
            Duration.ofNanos(200_000), Duration.ofNanos(500_000), Duration.ofMillis(1), Duration.ofMillis(2),
            Duration.ofMillis(5), Duration.ofMillis(10), Duration.ofMillis(25), Duration.ofMillis(50),
            Duration.ofMillis(100), Duration.ofMillis(250), Duration.ofMillis(500), Duration.ofSeconds(1)
    };

    private final Timer deliveryLatency, hop1Latency, hop2Latency;
    private final Timer hop1ConsumeWait, hop1QueueWait, hop1RouteLookup, hop1SeqGen, hop1ForwardWait;
    private final Timer hop2ConsumeWait, hop2QueueWait, watermarkCommitDuration, redisAppendLatency, nettyWriteCompletion;
    private final DistributionSummary inboundFrameSize, outboundFrameSize;
    private final Counter replayTotal, replayFramesTotal, replayCursorExpired, deliveredFramesTotal, noLocalSubscriberTotal;
    private final Counter hop1ConsumedTotal, watermarkCommitsTotal, watermarkCommitRecordsTotal, watermarkSeekRetriesTotal, inboundRateLimitedTotal;
    private final List<PartitionOffsetWatermarkTracker> watermarkTrackers = new CopyOnWriteArrayList<>();

    public GatewayMetrics(MeterRegistry r) {
        this.deliveryLatency = timer(r, "relaygate.delivery.latency", "Gateway ingress to Netty outbound delivery latency (E2E / TTFT)", DELIVERY_SLOS);
        this.hop1Latency = timer(r, "relaygate.kafka.hop1.latency", "Kafka Hop-1 (rg.bus -> route lookup -> rg.inst.* forward) latency", HOP_SLOS);
        this.hop2Latency = timer(r, "relaygate.kafka.hop2.latency", "Kafka Hop-2 (rg.inst.* -> RingBuffer -> Netty fan-out) latency", HOP_SLOS);
        this.hop1ConsumeWait = timer(r, "relaygate.kafka.hop1.consume_wait", "Kafka Hop-1 broker record timestamp to consumer wait", STAGE_SLOS);
        this.hop1QueueWait = timer(r, "relaygate.kafka.hop1.queue_wait", "Kafka Hop-1 onMessage to routeAffinityExecutor start wait", STAGE_SLOS);
        this.hop1RouteLookup = timer(r, "relaygate.kafka.hop1.route_lookup", "Redis route lookup duration inside Hop-1", STAGE_SLOS);
        this.hop1SeqGen = timer(r, "relaygate.kafka.hop1.seq_gen", "Redis per-channel sequence generation duration inside Hop-1", STAGE_SLOS);
        this.hop1ForwardWait = timer(r, "relaygate.kafka.hop1.forward_wait", "Hop-1 Kafka instance-topic producer send completion wait", STAGE_SLOS);
        this.hop2ConsumeWait = timer(r, "relaygate.kafka.hop2.consume_wait", "Kafka Hop-2 broker record timestamp to consumer wait", STAGE_SLOS);
        this.hop2QueueWait = timer(r, "relaygate.kafka.hop2.queue_wait", "Kafka Hop-2 onMessage to deliveryAffinityExecutor start wait", STAGE_SLOS);
        this.watermarkCommitDuration = timer(r, "relaygate.kafka.watermark.commit.duration", "Kafka watermark batch commitSync duration", COMMIT_SLOS);
        this.redisAppendLatency = timer(r, "relaygate.redis.ringbuffer.append", "Redis RingBuffer Lua append duration", STAGE_SLOS);
        this.nettyWriteCompletion = timer(r, "relaygate.netty.write_completion", "Netty writeAndFlush to ChannelFuture completion duration", STAGE_SLOS);

        this.inboundFrameSize = frameSummary(r, "inbound");
        this.outboundFrameSize = frameSummary(r, "outbound");

        this.replayTotal = counter(r, "relaygate.replay.total", "Total RingBuffer replay requests handled");
        this.replayFramesTotal = counter(r, "relaygate.replay.frames.total", "Total DATA frames replayed from RingBuffer");
        this.replayCursorExpired = counter(r, "relaygate.replay.cursor_expired", "Total replay requests rejected with cursor_expired");
        this.deliveredFramesTotal = counter(r, "relaygate.delivery.frames.total", "Total DATA frames accepted for outbound Netty write");
        this.noLocalSubscriberTotal = counter(r, "relaygate.route.no_local_subscriber", "Total routed DATA envelopes with zero local subscribers");
        this.hop1ConsumedTotal = counter(r, "relaygate.kafka.hop1.consumed", "Total envelopes consumed by Hop-1 router from rg.bus");
        this.watermarkCommitsTotal = counter(r, "relaygate.kafka.watermark.commits", "Total Kafka watermark batch commitSync calls");
        this.watermarkCommitRecordsTotal = counter(r, "relaygate.kafka.watermark.commit.records", "Total Kafka offsets advanced by watermark commits");
        this.watermarkSeekRetriesTotal = counter(r, "relaygate.kafka.watermark.seek_retries", "Total Kafka partition seek retries triggered by failed heads");
        this.inboundRateLimitedTotal = counter(r, "relaygate.inbound.rate_limited", "Total inbound WS frames rejected by rate limiting");

        Gauge.builder("relaygate.kafka.watermark.inflight", watermarkTrackers,
                        list -> list.stream().mapToDouble(PartitionOffsetWatermarkTracker::totalInFlight).sum())
                .description("Total uncommitted in-flight Kafka offsets").register(r);
        Gauge.builder("relaygate.kafka.watermark.paused_partitions", watermarkTrackers,
                        list -> list.stream().mapToDouble(PartitionOffsetWatermarkTracker::pausedPartitions).sum())
                .description("Total Kafka partitions paused by watermark backpressure").register(r);
        Gauge.builder("relaygate.netty.direct.memory.bytes", PooledByteBufAllocator.DEFAULT.metric(),
                        m -> (double) m.usedDirectMemory())
                .description("Netty PooledByteBufAllocator used direct memory in bytes").register(r);
    }

    private static Timer timer(MeterRegistry r, String name, String desc, Duration[] slos) {
        return Timer.builder(name).description(desc).serviceLevelObjectives(slos).register(r);
    }

    private static Counter counter(MeterRegistry r, String name, String desc) {
        return Counter.builder(name).description(desc).register(r);
    }

    private static DistributionSummary frameSummary(MeterRegistry r, String dir) {
        return DistributionSummary.builder("relaygate.frame.size.bytes").description("WS text frame UTF-8 size")
                .baseUnit("bytes").tag("direction", dir)
                .serviceLevelObjectives(64, 256, 1024, 4096, 16384, 65536, 262144).register(r);
    }

    public void recordDeliveryLatencyMillis(long ms) { deliveryLatency.record(Math.max(0L, ms), TimeUnit.MILLISECONDS); }
    public void recordHop1LatencyNanos(long ns) { hop1Latency.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop2LatencyNanos(long ns) { hop2Latency.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop1ConsumeWaitMillis(long ms) { hop1ConsumeWait.record(Math.max(0L, ms), TimeUnit.MILLISECONDS); }
    public void recordHop1QueueWaitNanos(long ns) { hop1QueueWait.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop1RouteLookupNanos(long ns) { hop1RouteLookup.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop1SeqGenNanos(long ns) { hop1SeqGen.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop1ForwardWaitNanos(long ns) { hop1ForwardWait.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordHop2ConsumeWaitMillis(long ms) { hop2ConsumeWait.record(Math.max(0L, ms), TimeUnit.MILLISECONDS); }
    public void recordHop2QueueWaitNanos(long ns) { hop2QueueWait.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordRedisAppendNanos(long ns) { redisAppendLatency.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordNettyWriteCompletionNanos(long ns) { nettyWriteCompletion.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordWatermarkCommitDurationNanos(long ns) { watermarkCommitDuration.record(Math.max(0L, ns), TimeUnit.NANOSECONDS); }
    public void recordInboundFrameSize(int b) { if (b >= 0) inboundFrameSize.record(b); }
    public void recordOutboundFrameSize(int b) { if (b >= 0) outboundFrameSize.record(b); }
    public void incrementReplayTotal() { replayTotal.increment(); }
    public void incrementReplayFrames(int n) { if (n > 0) replayFramesTotal.increment(n); }
    public void incrementReplayCursorExpired() { replayCursorExpired.increment(); }
    public void incrementDeliveredFrames(int n) { if (n > 0) deliveredFramesTotal.increment(n); }
    public void incrementNoLocalSubscriber() { noLocalSubscriberTotal.increment(); }
    public void incrementHop1Consumed() { hop1ConsumedTotal.increment(); }
    public void incrementWatermarkCommits() { watermarkCommitsTotal.increment(); }
    public void incrementWatermarkCommitRecords(long n) { if (n > 0L) watermarkCommitRecordsTotal.increment(n); }
    public void incrementWatermarkSeekRetries() { watermarkSeekRetriesTotal.increment(); }
    public void incrementInboundRateLimited() { inboundRateLimitedTotal.increment(); }
    public void registerWatermarkTracker(PartitionOffsetWatermarkTracker t) { if (t != null) watermarkTrackers.add(t); }
}
