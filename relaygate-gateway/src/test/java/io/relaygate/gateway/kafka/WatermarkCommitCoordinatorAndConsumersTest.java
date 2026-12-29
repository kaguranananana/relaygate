package io.relaygate.gateway.kafka;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.channel.embedded.EmbeddedChannel;
import io.relaygate.gateway.buffer.InMemoryRingBufferService;
import io.relaygate.gateway.buffer.RingBufferRecord;
import io.relaygate.gateway.buffer.RingBufferService;
import io.relaygate.gateway.config.KafkaRoutingProperties;
import io.relaygate.gateway.core.AckTracker;
import io.relaygate.gateway.core.ChannelAffinityExecutor;
import io.relaygate.gateway.core.MessageDeduplicator;
import io.relaygate.gateway.core.MessageRouter;
import io.relaygate.gateway.core.PerChannelSeqGenerator;
import io.relaygate.gateway.core.SubscriptionRegistry;
import io.relaygate.gateway.metrics.GatewayMetrics;
import io.relaygate.gateway.netty.ConnectionRegistry;
import io.relaygate.gateway.netty.NettyMessageDeliveryService;
import io.relaygate.gateway.routing.ChannelInstanceRoutingService;
import io.relaygate.gateway.routing.InMemoryRoutingRedisStore;
import io.relaygate.gateway.routing.TopicSlotClaimer;
import io.relaygate.protocol.ChannelName;
import io.relaygate.protocol.WSEnvelope;
import io.relaygate.protocol.WSEnvelopeCodec;
import io.relaygate.protocol.WSFrameType;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.event.ListenerContainerIdleEvent;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class WatermarkCommitCoordinatorAndConsumersTest {

    private final WSEnvelopeCodec codec = new WSEnvelopeCodec();

    @Test
    void coordinatorHandlesBackpressureIdleFlushRevokeLostAndCommitRetry() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(50, 2, 3, 1);
        metrics.registerWatermarkTracker(tracker);
        WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator("test", tracker, 200, metrics);

        TopicPartition tp = new TopicPartition("rg.bus", 0);
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(tp));

        // 3 records trigger pause (maxInFlight = 3)
        List<ConsumerRecord<String, String>> batch = List.of(
                new ConsumerRecord<>("rg.bus", 0, 0L, "k", "v"),
                new ConsumerRecord<>("rg.bus", 0, 1L, "k", "v"),
                new ConsumerRecord<>("rg.bus", 0, 2L, "k", "v"));
        Map<TopicPartition, Long> epochs = coordinator.registerBatch(batch);
        long epoch = epochs.get(tp);
        coordinator.afterPollBatch(consumer);

        assertThat(consumer.paused()).containsExactly(tp);
        assertThat(registry.find("relaygate.kafka.watermark.inflight").gauge().value()).isEqualTo(3.0);
        assertThat(registry.find("relaygate.kafka.watermark.paused_partitions").gauge().value()).isEqualTo(1.0);

        // Complete 2 records -> batch threshold (2) flushes commitSync AND inFlight=1 <= resume(1) resumes!
        coordinator.markDone(tp, epoch, 0L);
        coordinator.markDone(tp, epoch, 1L);
        coordinator.onIdle(consumer, List.of(tp));

        assertThat(consumer.paused()).isEmpty();
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(2L);
        assertThat(registry.counter("relaygate.kafka.watermark.commits").count()).isEqualTo(1.0);
        assertThat(registry.counter("relaygate.kafka.watermark.commit.records").count()).isEqualTo(2.0);
        assertThat(registry.timer("relaygate.kafka.watermark.commit.duration").count()).isEqualTo(1L);
        assertThat(registry.find("relaygate.kafka.watermark.inflight").gauge().value()).isEqualTo(1.0);
        assertThat(registry.find("relaygate.kafka.watermark.paused_partitions").gauge().value()).isEqualTo(0.0);

        // Trailing single record flushes via idle event once interval elapses
        coordinator.markDone(tp, epoch, 2L);
        try {
            Thread.sleep(60);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        coordinator.onIdle(consumer, List.of(tp));
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(3L);
        assertThat(registry.counter("relaygate.kafka.watermark.commits").count()).isEqualTo(2.0);
        assertThat(registry.counter("relaygate.kafka.watermark.commit.records").count()).isEqualTo(3.0);

        // Revoke commits completed prefix and clears state
        long epochRevoke = coordinator.registerBatch(List.of(
                new ConsumerRecord<>("rg.bus", 0, 3L, "k", "v"),
                new ConsumerRecord<>("rg.bus", 0, 4L, "k", "v"))).get(tp);
        coordinator.markDone(tp, epochRevoke, 3L);
        coordinator.markFailed(tp, epochRevoke, 4L);
        coordinator.onPartitionsRevokedBeforeCommit(consumer, List.of(tp));
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(4L);
        assertThat(tracker.trackedPartitionCount()).isZero();
        assertThat(tracker.totalInFlight()).isZero();

        // Lost NEVER commits and clears state
        long epochLost = coordinator.registerBatch(List.of(
                new ConsumerRecord<>("rg.bus", 0, 4L, "k", "v"))).get(tp);
        coordinator.markDone(tp, epochLost, 4L);
        coordinator.onPartitionsLost(consumer, List.of(tp));
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(4L);
        assertThat(tracker.trackedPartitionCount()).isZero();
    }

    @Test
    void failedHeadTriggersCommitPrefixSeekResumeEpochFenceAndAdvancesWithoutDeadlock() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        // High interval & batch size to prove failed-head recovery forces prefix commit before seek
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(60_000, 500, 3, 1);
        metrics.registerWatermarkTracker(tracker);
        WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator("seek-test", tracker, 100, metrics);

        TopicPartition tp = new TopicPartition("rg.bus", 0);
        MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer.assign(List.of(tp));
        consumer.updateBeginningOffsets(Map.of(tp, 0L));

        // 3 records trigger pause (maxInFlight = 3)
        long epoch1 = coordinator.registerBatch(List.of(
                new ConsumerRecord<>("rg.bus", 0, 0L, "k", "v0"),
                new ConsumerRecord<>("rg.bus", 0, 1L, "k", "v1"),
                new ConsumerRecord<>("rg.bus", 0, 2L, "k", "v2"))).get(tp);
        coordinator.afterPollBatch(consumer);
        assertThat(consumer.paused()).containsExactly(tp);
        assertThat(tracker.pausedPartitions()).isEqualTo(1);

        // Offset 0 succeeds, offset 1 fails transiently, offset 2 succeeds
        coordinator.markDone(tp, epoch1, 0L);
        coordinator.markFailed(tp, epoch1, 1L);
        coordinator.markDone(tp, epoch1, 2L);

        // Idle cycle must flush prefix (next=1), seek back to 1, resume partition, bump epoch, increment metric
        coordinator.onIdle(consumer, List.of(tp));
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(1L);
        assertThat(consumer.position(tp)).isEqualTo(1L);
        assertThat(consumer.paused()).isEmpty();
        assertThat(tracker.pausedPartitions()).isZero();
        assertThat(tracker.totalInFlight()).isZero();
        assertThat(registry.counter("relaygate.kafka.watermark.seek_retries").count()).isEqualTo(1.0);

        // Re-poll offset 1 and 2 with new epoch; stale epoch1 completion must be ignored
        long epoch2 = coordinator.registerBatch(List.of(
                new ConsumerRecord<>("rg.bus", 0, 1L, "k", "v1"),
                new ConsumerRecord<>("rg.bus", 0, 2L, "k", "v2"))).get(tp);
        assertThat(epoch2).isNotEqualTo(epoch1);
        coordinator.markDone(tp, epoch1, 1L);
        coordinator.markDone(tp, epoch1, 2L);
        assertThat(tracker.totalInFlight()).isEqualTo(2L);

        // Completing re-polled records under epoch2 advances watermark cleanly to 3
        coordinator.markDone(tp, epoch2, 1L);
        coordinator.markDone(tp, epoch2, 2L);
        assertThat(tracker.totalInFlight()).isZero();
        // Force commit check via revoke
        coordinator.onPartitionsRevokedBeforeCommit(consumer, List.of(tp));
        assertThat(consumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(3L);
    }

    @Test
    void commitFailureDoesNotAdvanceCommittedOffsetAndRetriesNextCycle() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(10, 1, 100, 50);
        WatermarkCommitCoordinator coordinator = new WatermarkCommitCoordinator("retry-test", tracker, 100, metrics);

        TopicPartition tp = new TopicPartition("rg.bus", 0);
        AtomicInteger attempts = new AtomicInteger();
        MockConsumer<String, String> flakyConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST) {
            @Override
            public void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
                if (attempts.incrementAndGet() == 1) {
                    throw new CommitFailedException("transient rebalance");
                }
                super.commitSync(offsets);
            }
        };
        flakyConsumer.assign(List.of(tp));
        long epoch = coordinator.registerBatch(List.of(new ConsumerRecord<>("rg.bus", 0, 0L, "k", "v"))).get(tp);
        coordinator.markDone(tp, epoch, 0L);

        // First commit fails
        coordinator.afterPollBatch(flakyConsumer);
        assertThat(attempts.get()).isEqualTo(1);
        assertThat(flakyConsumer.committed(Set.of(tp)).get(tp)).isNull();
        assertThat(registry.counter("relaygate.kafka.watermark.commits").count()).isZero();

        // Second commit succeeds with the exact same offset!
        coordinator.afterPollBatch(flakyConsumer);
        assertThat(attempts.get()).isEqualTo(2);
        assertThat(flakyConsumer.committed(Set.of(tp)).get(tp).offset()).isEqualTo(1L);
        assertThat(registry.counter("relaygate.kafka.watermark.commits").count()).isEqualTo(1.0);
        assertThat(registry.counter("relaygate.kafka.watermark.commit.records").count()).isEqualTo(1.0);
    }

    @Test
    void idleEventDispatcherRoutesOnlyToMatchingContainer() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        GatewayMetrics metrics = new GatewayMetrics(registry);
        WatermarkIdleEventDispatcher dispatcher = new WatermarkIdleEventDispatcher();

        KafkaRoutingProperties props = new KafkaRoutingProperties();
        PartitionOffsetWatermarkTracker t1 = new PartitionOffsetWatermarkTracker(10, 100, 100, 50);
        PartitionOffsetWatermarkTracker t2 = new PartitionOffsetWatermarkTracker(10, 100, 100, 50);
        WatermarkCommitCoordinator coord1 = new WatermarkCommitCoordinator("c1", t1, 100, metrics);
        WatermarkCommitCoordinator coord2 = new WatermarkCommitCoordinator("c2", t2, 100, metrics);

        ConcurrentMessageListenerContainer<String, String> c1 = KafkaGatewayConfig.buildWatermarkContainer(
                props, "rg.bus", "g1", (records, consumer) -> { }, coord1, registry);
        ConcurrentMessageListenerContainer<String, String> c2 = KafkaGatewayConfig.buildWatermarkContainer(
                props, "rg.inst.0", "g2", (records, consumer) -> { }, coord2, registry);
        dispatcher.register(c1, coord1);
        dispatcher.register(c2, coord2);

        TopicPartition tp1 = new TopicPartition("rg.bus", 0);
        TopicPartition tp2 = new TopicPartition("rg.inst.0", 0);
        MockConsumer<String, String> consumer1 = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        MockConsumer<String, String> consumer2 = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        consumer1.assign(List.of(tp1));
        consumer2.assign(List.of(tp2));

        long e1 = coord1.registerBatch(List.of(new ConsumerRecord<>("rg.bus", 0, 0L, "k", "v"))).get(tp1);
        long e2 = coord2.registerBatch(List.of(new ConsumerRecord<>("rg.inst.0", 0, 0L, "k", "v"))).get(tp2);
        coord1.markDone(tp1, e1, 0L);
        coord2.markDone(tp2, e2, 0L);

        try {
            Thread.sleep(20);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        // Only c1 gets idle event -> ONLY consumer1 commits
        dispatcher.onApplicationEvent(new ListenerContainerIdleEvent(
                c1, c1, 20L, "c1", List.of(tp1), consumer1, false));

        assertThat(consumer1.committed(Set.of(tp1)).get(tp1).offset()).isEqualTo(1L);
        assertThat(consumer2.committed(Set.of(tp2)).get(tp2)).isNull();
    }

    @Test
    void allThreeConsumersSupportWatermarkBatchModeAndPreserveAtLeastOnceAndBroadcastMetrics() throws Exception {
        InMemoryRoutingRedisStore store = new InMemoryRoutingRedisStore();
        KafkaRoutingProperties config = new KafkaRoutingProperties();
        config.setInstanceTopicPool(List.of("rg.inst.0"));

        try (TopicSlotClaimer slot = new TopicSlotClaimer(store, config, "gw-0", true);
             ChannelAffinityExecutor exec = new ChannelAffinityExecutor("wm-test", 2, 64)) {
            slot.claim();
            ChannelInstanceRoutingService routing = new ChannelInstanceRoutingService(store, slot, "rg:route:");
            ChannelName ch = ChannelName.parse("session:wm-1");
            routing.register("sub-1", ch);

            SimpleMeterRegistry meters = new SimpleMeterRegistry();
            GatewayMetrics metrics = new GatewayMetrics(meters);

            // 1) Hop-1: poison frame (0) + valid (1) + failed send (2) + valid (3) -> commits ONLY 2
            InstanceTopicPublisher selectivePublisher = (topic, env) -> {
                if ("fail-2".equals(env.getId())) {
                    return CompletableFuture.failedFuture(new RuntimeException("broker down"));
                }
                return CompletableFuture.completedFuture(null);
            };
            BusRouterConsumer hop1 = new BusRouterConsumer(
                    routing, slot, selectivePublisher, new PerChannelSeqGenerator(), exec, codec, false, meters, metrics);
            PartitionOffsetWatermarkTracker hop1Tracker = new PartitionOffsetWatermarkTracker(10, 100, 100, 50);
            WatermarkCommitCoordinator hop1Coord = new WatermarkCommitCoordinator("hop1", hop1Tracker, 100, metrics);
            BatchConsumerAwareMessageListener<String, String> hop1Batch = hop1.asWatermarkBatchListener(hop1Coord);

            TopicPartition busTp = new TopicPartition("rg.bus", 0);
            MockConsumer<String, String> hop1Consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
            hop1Consumer.assign(List.of(busTp));
            hop1Batch.onMessage(List.of(
                    new ConsumerRecord<>("rg.bus", 0, 0L, ch.value(), "{bad-json"),
                    new ConsumerRecord<>("rg.bus", 0, 1L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("ok-1").channel(ch).payload("a").build())),
                    new ConsumerRecord<>("rg.bus", 0, 2L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("fail-2").channel(ch).payload("b").build())),
                    new ConsumerRecord<>("rg.bus", 0, 3L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("ok-3").channel(ch).payload("c").build()))
            ), hop1Consumer);
            Thread.sleep(60);
            hop1Coord.onIdle(hop1Consumer, List.of(busTp));
            assertThat(hop1Consumer.committed(Set.of(busTp)).get(busTp).offset()).isEqualTo(2L);

            // 2) Hop-2: valid (0) + transient RingBuffer error (1) + valid (2) -> commits ONLY 1
            RingBufferService flakyRb = new RingBufferService() {
                @Override
                public long append(ChannelName channel, RingBufferRecord record) {
                    if ("rb-fail".equals(record.messageId())) {
                        throw new RuntimeException("redis timeout");
                    }
                    return record.seq();
                }

                @Override
                public List<RingBufferRecord> replay(ChannelName channel, long lastSeq) {
                    return List.of();
                }

                @Override
                public long latestSeq(ChannelName channel) {
                    return 0;
                }

                @Override
                public String storageType() {
                    return "flaky";
                }
            };
            SubscriptionRegistry subs = new SubscriptionRegistry();
            MessageRouter hop2Router = new MessageRouter(
                    flakyRb, subs, (e, t) -> t.size(),
                    new MessageDeduplicator(), new PerChannelSeqGenerator(),
                    new AckTracker(Duration.ofSeconds(30), 3), meters, metrics);
            DeliveryTopicConsumer hop2 = new DeliveryTopicConsumer(
                    hop2Router, subs, routing, exec, codec, false, meters, metrics);
            PartitionOffsetWatermarkTracker hop2Tracker = new PartitionOffsetWatermarkTracker(10, 100, 100, 50);
            WatermarkCommitCoordinator hop2Coord = new WatermarkCommitCoordinator("hop2", hop2Tracker, 100, metrics);
            BatchConsumerAwareMessageListener<String, String> hop2Batch = hop2.asWatermarkBatchListener(hop2Coord);

            TopicPartition instTp = new TopicPartition("rg.inst.0", 0);
            MockConsumer<String, String> hop2Consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
            hop2Consumer.assign(List.of(instTp));
            hop2Batch.onMessage(List.of(
                    new ConsumerRecord<>("rg.inst.0", 0, 0L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("rb-ok").channel(ch).payload("a").build())),
                    new ConsumerRecord<>("rg.inst.0", 0, 1L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("rb-fail").channel(ch).payload("b").build())),
                    new ConsumerRecord<>("rg.inst.0", 0, 2L, ch.value(),
                            codec.encode(WSEnvelope.builder(WSFrameType.DATA).id("rb-after").channel(ch).payload("c").build()))
            ), hop2Consumer);
            Thread.sleep(60);
            hop2Coord.onIdle(hop2Consumer, List.of(instTp));
            assertThat(hop2Consumer.committed(Set.of(instTp)).get(instTp).offset()).isEqualTo(1L);

            // 3) Broadcast: records delivery.latency + broadcast consume_wait/latency/consumed and commits
            ConnectionRegistry connections = new ConnectionRegistry();
            EmbeddedChannel embedded = new EmbeddedChannel();
            connections.register("sub-1", embedded);
            SubscriptionRegistry bcSubs = new SubscriptionRegistry();
            bcSubs.subscribe("sub-1", ch.value());
            MessageRouter bcRouter = new MessageRouter(
                    new InMemoryRingBufferService(10), bcSubs,
                    new NettyMessageDeliveryService(connections, codec, metrics),
                    new MessageDeduplicator(), new PerChannelSeqGenerator(),
                    new AckTracker(Duration.ofSeconds(30), 3), meters, metrics);
            BroadcastBusConsumer broadcast = new BroadcastBusConsumer(bcRouter, exec, codec, false, meters, metrics);
            PartitionOffsetWatermarkTracker bcTracker = new PartitionOffsetWatermarkTracker(10, 100, 100, 50);
            WatermarkCommitCoordinator bcCoord = new WatermarkCommitCoordinator("bc", bcTracker, 100, metrics);
            BatchConsumerAwareMessageListener<String, String> bcBatch = broadcast.asWatermarkBatchListener(bcCoord);

            MockConsumer<String, String> bcConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
            bcConsumer.assign(List.of(busTp));
            long sentTs = System.currentTimeMillis() - 12L;
            WSEnvelope bcEnv = WSEnvelope.builder(WSFrameType.DATA)
                    .id("bc-1").channel(ch).serverTimestamp(sentTs).payload(Map.of("delta", "hi")).build();
            bcBatch.onMessage(List.of(
                    new ConsumerRecord<>("rg.bus", 0, 0L, 0L, null, 0, 0, ch.value(), codec.encode(bcEnv),
                            new org.apache.kafka.common.header.internals.RecordHeaders(), java.util.Optional.empty())
            ), bcConsumer);
            Thread.sleep(60);
            bcCoord.onIdle(bcConsumer, List.of(busTp));
            assertThat(bcConsumer.committed(Set.of(busTp)).get(busTp).offset()).isEqualTo(1L);
            assertThat(meters.counter("relaygate.kafka.broadcast.consumed").count()).isEqualTo(1.0);
            assertThat(meters.timer("relaygate.delivery.latency").count()).isEqualTo(1L);
            assertThat(meters.timer("relaygate.kafka.broadcast.latency").count()).isEqualTo(1L);
            embedded.finishAndReleaseAll();
        }
    }
}
