package io.relaygate.gateway.kafka;

import io.relaygate.gateway.metrics.GatewayMetrics;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.ConsumerAwareRebalanceListener;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Coordinates consumer-poll-thread-only Kafka operations ({@code commitSync}, {@code pause},
 * {@code resume}, rebalance revoke/lost handling) around a {@link PartitionOffsetWatermarkTracker}.
 *
 * <p>Verified against Spring Kafka 3.2.5 bytecode:
 * <ul>
 *   <li>{@code BatchConsumerAwareMessageListener.onMessage(records, consumer)} runs on the poll thread.</li>
 *   <li>{@code ConsumerAwareRebalanceListener.onPartitionsRevokedBeforeCommit} and
 *       {@code onPartitionsLost} run on the poll thread.</li>
 *   <li>{@code ListenerContainerIdleEvent} is published synchronously on the poll thread under
 *       Spring's default {@code SimpleApplicationEventMulticaster}.</li>
 * </ul>
 */
public class WatermarkCommitCoordinator implements ConsumerAwareRebalanceListener {

    private static final Logger log = LoggerFactory.getLogger(WatermarkCommitCoordinator.class);

    private final String name;
    private final PartitionOffsetWatermarkTracker tracker;
    private final long revokeDrainMillis;
    private final GatewayMetrics metrics;

    public WatermarkCommitCoordinator(String name,
                                      PartitionOffsetWatermarkTracker tracker,
                                      long revokeDrainMillis,
                                      GatewayMetrics metrics) {
        this.name = name;
        this.tracker = tracker;
        this.revokeDrainMillis = Math.max(0L, revokeDrainMillis);
        this.metrics = metrics;
    }

    public PartitionOffsetWatermarkTracker tracker() {
        return tracker;
    }

    /**
     * Registers all records in a polled batch on the consumer thread BEFORE async dispatch,
     * preserving strict per-partition poll order and returning epoch tokens per partition.
     */
    public Map<TopicPartition, Long> registerBatch(List<ConsumerRecord<String, String>> records) {
        if (records == null || records.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, List<Long>> grouped = new HashMap<>();
        for (ConsumerRecord<String, String> record : records) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            grouped.computeIfAbsent(tp, ignored -> new ArrayList<>()).add(record.offset());
        }
        Map<TopicPartition, Long> epochs = new HashMap<>(grouped.size());
        for (Map.Entry<TopicPartition, List<Long>> entry : grouped.entrySet()) {
            long epoch = tracker.registerBatch(entry.getKey(), entry.getValue());
            epochs.put(entry.getKey(), epoch);
        }
        return epochs;
    }

    public void markDone(TopicPartition tp, long epoch, long offset) {
        tracker.markDone(tp, epoch, offset);
    }

    public void markFailed(TopicPartition tp, long epoch, long offset) {
        tracker.markFailed(tp, epoch, offset);
    }

    /**
     * Called on the consumer poll thread after dispatching a polled batch.
     * Flushes ready watermarks if batch/interval threshold is met, rewinds any partition wedged
     * on a failed head offset, and applies pause/resume backpressure.
     */
    public void afterPollBatch(Consumer<?, ?> consumer) {
        processPollThreadCycle(consumer, consumer.assignment());
    }

    /**
     * Called on the consumer poll thread upon {@code ListenerContainerIdleEvent}.
     * Flushes trailing completed watermarks whose interval elapsed, rewinds any partition wedged
     * on a failed head offset, and resumes drained partitions.
     */
    public void onIdle(Consumer<?, ?> consumer, Collection<TopicPartition> ownedPartitions) {
        if (consumer == null) {
            return;
        }
        Collection<TopicPartition> target = (ownedPartitions == null || ownedPartitions.isEmpty())
                ? consumer.assignment()
                : ownedPartitions;
        processPollThreadCycle(consumer, target);
    }

    private void processPollThreadCycle(Consumer<?, ?> consumer,
                                        Collection<TopicPartition> ownedPartitions) {
        boolean hasFailedHead = hasAnyFailedHead(ownedPartitions);
        flushReadyCommits(consumer, ownedPartitions, hasFailedHead);
        if (hasFailedHead) {
            recoverFailedHeads(consumer, ownedPartitions);
        }
        manageBackpressure(consumer, ownedPartitions);
    }

    private boolean hasAnyFailedHead(Collection<TopicPartition> ownedPartitions) {
        if (ownedPartitions == null || ownedPartitions.isEmpty()) {
            return false;
        }
        for (TopicPartition tp : ownedPartitions) {
            if (tracker.findFailedHead(tp) >= 0L) {
                return true;
            }
        }
        return false;
    }

    private void recoverFailedHeads(Consumer<?, ?> consumer,
                                    Collection<TopicPartition> ownedPartitions) {
        for (TopicPartition tp : ownedPartitions) {
            long failedOffset = tracker.findFailedHead(tp);
            if (failedOffset < 0L) {
                continue;
            }
            boolean wasPaused = tracker.isPaused(tp);
            try {
                consumer.seek(tp, failedOffset);
                if (wasPaused) {
                    consumer.resume(List.of(tp));
                }
                tracker.rewindPartitionAfterSeek(tp);
                metrics.incrementWatermarkSeekRetries();
                log.warn("watermark failed head rewound for retry consumer={} tp={} seekOffset={} wasPaused={}",
                        name, tp, failedOffset, wasPaused);
            } catch (WakeupException wakeup) {
                throw wakeup;
            } catch (IllegalStateException notAssigned) {
                log.warn("watermark seek skipped (partition unassigned) consumer={} tp={} seekOffset={}",
                        name, tp, failedOffset, notAssigned);
            }
        }
    }

    private void flushReadyCommits(Consumer<?, ?> consumer,
                                   Collection<TopicPartition> ownedPartitions,
                                   boolean forceAll) {
        PartitionOffsetWatermarkTracker.CommitBatch batch =
                tracker.snapshotReadyCommits(ownedPartitions, System.nanoTime(), forceAll);
        if (batch.isEmpty()) {
            return;
        }
        commitBatchSync(consumer, batch);
    }

    private void manageBackpressure(Consumer<?, ?> consumer,
                                    Collection<TopicPartition> ownedPartitions) {
        if (ownedPartitions == null || ownedPartitions.isEmpty()) {
            return;
        }
        List<TopicPartition> toPause = null;
        List<TopicPartition> toResume = null;
        for (TopicPartition tp : ownedPartitions) {
            if (tracker.shouldPause(tp)) {
                if (toPause == null) {
                    toPause = new ArrayList<>();
                }
                toPause.add(tp);
            } else if (tracker.shouldResume(tp)) {
                if (toResume == null) {
                    toResume = new ArrayList<>();
                }
                toResume.add(tp);
            }
        }
        if (toPause != null) {
            consumer.pause(toPause);
            for (TopicPartition tp : toPause) {
                tracker.markPaused(tp);
            }
            log.debug("watermark backpressure paused consumer={} partitions={}", name, toPause);
        }
        if (toResume != null) {
            consumer.resume(toResume);
            for (TopicPartition tp : toResume) {
                tracker.markResumed(tp);
            }
            log.debug("watermark backpressure resumed consumer={} partitions={}", name, toResume);
        }
    }

    private void commitBatchSync(Consumer<?, ?> consumer,
                                 PartitionOffsetWatermarkTracker.CommitBatch batch) {
        long startNanos = System.nanoTime();
        try {
            consumer.commitSync(batch.offsets());
            long elapsedNanos = System.nanoTime() - startNanos;
            tracker.confirmCommitted(batch);
            metrics.recordWatermarkCommitDurationNanos(elapsedNanos);
            metrics.incrementWatermarkCommits();
            metrics.incrementWatermarkCommitRecords(batch.recordCount());
        } catch (WakeupException wakeup) {
            throw wakeup;
        } catch (CommitFailedException commitFailed) {
            metrics.recordWatermarkCommitDurationNanos(System.nanoTime() - startNanos);
            log.warn("watermark commitSync rejected (rebalance in progress) consumer={} offsets={}",
                    name, batch.offsets(), commitFailed);
        } catch (RuntimeException ex) {
            metrics.recordWatermarkCommitDurationNanos(System.nanoTime() - startNanos);
            log.error("watermark commitSync failed (will retry next cycle) consumer={} offsets={}",
                    name, batch.offsets(), ex);
        }
    }

    @Override
    public void onPartitionsRevokedBeforeCommit(Consumer<?, ?> consumer,
                                                Collection<TopicPartition> partitions) {
        if (partitions == null || partitions.isEmpty()) {
            return;
        }
        try {
            PartitionOffsetWatermarkTracker.CommitBatch batch =
                    tracker.drainAndSnapshotForRevoke(partitions, revokeDrainMillis);
            if (!batch.isEmpty()) {
                commitBatchSync(consumer, batch);
            }
        } finally {
            tracker.clearPartitions(partitions);
        }
    }

    @Override
    public void onPartitionsLost(Consumer<?, ?> consumer,
                                 Collection<TopicPartition> partitions) {
        // NEVER commit lost partitions — another consumer may already own them.
        tracker.clearPartitions(partitions);
    }

    @Override
    public void onPartitionsAssigned(Consumer<?, ?> consumer,
                                     Collection<TopicPartition> partitions) {
        log.debug("watermark partitions assigned consumer={} partitions={}", name, partitions);
    }
}
