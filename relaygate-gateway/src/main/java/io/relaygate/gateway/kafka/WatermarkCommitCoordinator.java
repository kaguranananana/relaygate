package io.relaygate.gateway.kafka;

import io.relaygate.gateway.metrics.GatewayMetrics;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.BatchConsumerAwareMessageListener;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

import java.util.*;
import java.util.function.BiConsumer;

/** Coordinates poll-thread-only Kafka operations (commitSync, pause/resume, seek, rebalance) around a watermark tracker. */
public class WatermarkCommitCoordinator implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(WatermarkCommitCoordinator.class);

    private final String name;
    private final PartitionOffsetWatermarkTracker tracker;
    private final long revokeDrainMillis;
    private final GatewayMetrics metrics;

    public WatermarkCommitCoordinator(String name, PartitionOffsetWatermarkTracker tracker,
                                      long revokeDrainMillis, GatewayMetrics metrics) {
        this.name = name;
        this.tracker = tracker;
        this.revokeDrainMillis = Math.max(0L, revokeDrainMillis);
        this.metrics = metrics;
    }

    public PartitionOffsetWatermarkTracker tracker() { return tracker; }

    /** Shared batch listener wrapper registering all offsets in poll order before async dispatch. */
    public BatchConsumerAwareMessageListener<String, String> bindBatchListener(
            BiConsumer<ConsumerRecord<String, String>, java.util.function.Consumer<Boolean>> recordDispatcher) {
        return (List<ConsumerRecord<String, String>> records, Consumer<?, ?> consumer) -> {
            if (records != null && !records.isEmpty()) {
                Map<TopicPartition, Long> epochs = registerBatch(records);
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    long epoch = epochs.get(tp);
                    long offset = record.offset();
                    recordDispatcher.accept(record, ok -> {
                        if (Boolean.TRUE.equals(ok)) markDone(tp, epoch, offset);
                        else markFailed(tp, epoch, offset);
                    });
                }
            }
            afterPollBatch(consumer);
        };
    }

    public Map<TopicPartition, Long> registerBatch(List<ConsumerRecord<String, String>> records) {
        if (records == null || records.isEmpty()) return Map.of();
        Map<TopicPartition, List<Long>> grouped = new HashMap<>();
        for (ConsumerRecord<String, String> r : records) {
            grouped.computeIfAbsent(new TopicPartition(r.topic(), r.partition()), ignored -> new ArrayList<>()).add(r.offset());
        }
        Map<TopicPartition, Long> epochs = new HashMap<>(grouped.size());
        grouped.forEach((tp, offsets) -> epochs.put(tp, tracker.registerBatch(tp, offsets)));
        return epochs;
    }

    public void markDone(TopicPartition tp, long epoch, long offset) { tracker.markDone(tp, epoch, offset); }
    public void markFailed(TopicPartition tp, long epoch, long offset) { tracker.markFailed(tp, epoch, offset); }

    public void afterPollBatch(Consumer<?, ?> consumer) { processPollThreadCycle(consumer, consumer.assignment()); }

    public void onIdle(Consumer<?, ?> consumer, Collection<TopicPartition> ownedPartitions) {
        if (consumer == null) return;
        Collection<TopicPartition> target = (ownedPartitions == null || ownedPartitions.isEmpty())
                ? consumer.assignment() : ownedPartitions;
        processPollThreadCycle(consumer, target);
    }

    private void processPollThreadCycle(Consumer<?, ?> consumer, Collection<TopicPartition> owned) {
        boolean hasFailedHead = owned != null && owned.stream().anyMatch(tp -> tracker.findFailedHead(tp) >= 0L);
        PartitionOffsetWatermarkTracker.CommitBatch batch =
                tracker.snapshotReadyCommits(owned, System.nanoTime(), hasFailedHead);
        if (!batch.isEmpty()) commitBatchSync(consumer, batch);
        if (hasFailedHead) recoverFailedHeads(consumer, owned);
        manageBackpressure(consumer, owned);
    }

    private void recoverFailedHeads(Consumer<?, ?> consumer, Collection<TopicPartition> owned) {
        for (TopicPartition tp : owned) {
            long failedOffset = tracker.findFailedHead(tp);
            if (failedOffset < 0L) continue;
            boolean wasPaused = tracker.isPaused(tp);
            try {
                consumer.seek(tp, failedOffset);
                if (wasPaused) consumer.resume(List.of(tp));
                tracker.rewindPartitionAfterSeek(tp);
                metrics.incrementWatermarkSeekRetries();
                log.warn("watermark failed head rewound for retry consumer={} tp={} seekOffset={} wasPaused={}",
                        name, tp, failedOffset, wasPaused);
            } catch (WakeupException w) {
                throw w;
            } catch (IllegalStateException notAssigned) {
                log.warn("watermark seek skipped (unassigned) consumer={} tp={} seekOffset={}", name, tp, failedOffset, notAssigned);
            }
        }
    }

    private void manageBackpressure(Consumer<?, ?> consumer, Collection<TopicPartition> owned) {
        if (owned == null || owned.isEmpty()) return;
        List<TopicPartition> toPause = null, toResume = null;
        for (TopicPartition tp : owned) {
            if (tracker.shouldPause(tp)) {
                (toPause == null ? (toPause = new ArrayList<>()) : toPause).add(tp);
            } else if (tracker.shouldResume(tp)) {
                (toResume == null ? (toResume = new ArrayList<>()) : toResume).add(tp);
            }
        }
        if (toPause != null) {
            consumer.pause(toPause);
            toPause.forEach(tracker::markPaused);
            log.debug("watermark backpressure paused consumer={} partitions={}", name, toPause);
        }
        if (toResume != null) {
            consumer.resume(toResume);
            toResume.forEach(tracker::markResumed);
            log.debug("watermark backpressure resumed consumer={} partitions={}", name, toResume);
        }
    }

    private void commitBatchSync(Consumer<?, ?> consumer, PartitionOffsetWatermarkTracker.CommitBatch batch) {
        long start = System.nanoTime();
        try {
            consumer.commitSync(batch.offsets());
            tracker.confirmCommitted(batch);
            metrics.recordWatermarkCommitDurationNanos(System.nanoTime() - start);
            metrics.incrementWatermarkCommits();
            metrics.incrementWatermarkCommitRecords(batch.recordCount());
        } catch (WakeupException w) {
            throw w;
        } catch (CommitFailedException e) {
            metrics.recordWatermarkCommitDurationNanos(System.nanoTime() - start);
            log.warn("watermark commitSync rejected (rebalance in progress) consumer={} offsets={}", name, batch.offsets(), e);
        } catch (RuntimeException ex) {
            metrics.recordWatermarkCommitDurationNanos(System.nanoTime() - start);
            log.error("watermark commitSync failed (will retry next cycle) consumer={} offsets={}", name, batch.offsets(), ex);
        }
    }

    @Override
    public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        if (partitions == null || partitions.isEmpty()) return;
        try {
            PartitionOffsetWatermarkTracker.CommitBatch batch = tracker.drainAndSnapshotForRevoke(partitions, revokeDrainMillis);
            if (!batch.isEmpty()) commitBatchSync(consumer, batch);
        } finally {
            tracker.clearPartitions(partitions);
        }
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        // NEVER commit lost partitions — another consumer may already own them.
        tracker.clearPartitions(partitions);
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        log.debug("watermark partitions assigned consumer={} partitions={}", name, partitions);
    }
}
