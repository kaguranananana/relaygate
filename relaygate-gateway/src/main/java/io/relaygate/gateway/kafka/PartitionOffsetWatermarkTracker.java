package io.relaygate.gateway.kafka;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe, per-partition sliding offset watermark tracker for at-least-once batched commits.
 *
 * <p>Uses fine-grained per-partition locking so distinct partitions never contend while guaranteeing:
 * <ul>
 *   <li>Strict poll-order tracking via {@link ArrayDeque} + O(1) offset lookup via {@link HashMap}
 *       (handles out-of-order completion and non-contiguous Kafka offsets cleanly).</li>
 *   <li>Watermarks advance ONLY across unbroken completed prefixes; any {@code PENDING} or
 *       {@code FAILED} offset strictly halts advancement (zero silent message loss).</li>
 *   <li>Per-partition epoch tokens prevent stale worker completions from before a rebalance from
 *       marking newly re-assigned offsets as completed.</li>
 *   <li>{@link #snapshotReadyCommits} does NOT advance committed state until
 *       {@link #confirmCommitted} is called after {@code commitSync} succeeds.</li>
 *   <li>High/low watermark predicates count all uncommitted offsets ahead of the watermark so
 *       memory remains strictly bounded even during head-of-line failures.</li>
 * </ul>
 */
public class PartitionOffsetWatermarkTracker {

    private static final byte STATE_PENDING = 0;
    private static final byte STATE_DONE = 1;
    private static final byte STATE_FAILED = 2;

    private final long commitIntervalNanos;
    private final int commitBatchSize;
    private final int maxInFlightPerPartition;
    private final int resumeInFlightPerPartition;

    private final ConcurrentHashMap<TopicPartition, PartitionState> partitions = new ConcurrentHashMap<>();
    private final AtomicLong epochSequence = new AtomicLong(1L);
    private final AtomicLong totalInFlight = new AtomicLong(0L);
    private final AtomicInteger pausedPartitionCount = new AtomicInteger(0);

    public PartitionOffsetWatermarkTracker(long commitIntervalMillis,
                                           int commitBatchSize,
                                           int maxInFlightPerPartition,
                                           int resumeInFlightPerPartition) {
        if (commitIntervalMillis < 0L) {
            throw new IllegalArgumentException("commitIntervalMillis must be >= 0");
        }
        if (commitBatchSize < 1) {
            throw new IllegalArgumentException("commitBatchSize must be >= 1");
        }
        if (maxInFlightPerPartition < 1) {
            throw new IllegalArgumentException("maxInFlightPerPartition must be >= 1");
        }
        if (resumeInFlightPerPartition < 0 || resumeInFlightPerPartition > maxInFlightPerPartition) {
            throw new IllegalArgumentException(
                    "resumeInFlightPerPartition must be in [0, maxInFlightPerPartition]");
        }
        this.commitIntervalNanos = TimeUnit.MILLISECONDS.toNanos(commitIntervalMillis);
        this.commitBatchSize = commitBatchSize;
        this.maxInFlightPerPartition = maxInFlightPerPartition;
        this.resumeInFlightPerPartition = resumeInFlightPerPartition;
    }

    /**
     * Registers polled offsets in strict poll order on the consumer thread before async dispatch.
     *
     * @return partition epoch token that must be passed to {@link #markDone} / {@link #markFailed}
     */
    public long registerBatch(TopicPartition tp, List<Long> offsets) {
        if (offsets == null || offsets.isEmpty()) {
            return stateFor(tp).epoch;
        }
        PartitionState state = stateFor(tp);
        synchronized (state) {
            int added = 0;
            for (Long rawOffset : offsets) {
                if (rawOffset == null) {
                    continue;
                }
                long offset = rawOffset;
                if (state.byOffset.containsKey(offset)) {
                    continue;
                }
                if (state.committedNextOffset >= 0L && offset < state.committedNextOffset) {
                    continue;
                }
                OffsetEntry entry = new OffsetEntry(offset);
                state.queue.addLast(entry);
                state.byOffset.put(offset, entry);
                state.pendingCount++;
                added++;
            }
            if (added > 0) {
                totalInFlight.addAndGet(added);
            }
            return state.epoch;
        }
    }

    /**
     * Marks an offset completed without an explicit epoch check (for single-generation callers/tests).
     */
    public void markDone(TopicPartition tp, long offset) {
        markOutcome(tp, -1L, offset, STATE_DONE);
    }

    /**
     * Marks an offset completed from a worker thread, ignoring stale rebalance epochs.
     */
    public void markDone(TopicPartition tp, long epoch, long offset) {
        markOutcome(tp, epoch, offset, STATE_DONE);
    }

    /**
     * Records a transient failure without an explicit epoch check (for single-generation callers/tests).
     */
    public void markFailed(TopicPartition tp, long offset) {
        markOutcome(tp, -1L, offset, STATE_FAILED);
    }

    /**
     * Records a transient failure from a worker thread, halting watermark advancement at/before this offset.
     */
    public void markFailed(TopicPartition tp, long epoch, long offset) {
        markOutcome(tp, epoch, offset, STATE_FAILED);
    }

    private void markOutcome(TopicPartition tp, long epoch, long offset, byte outcome) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return;
        }
        long nowNanos = System.nanoTime();
        synchronized (state) {
            if (epoch >= 0L && state.epoch != epoch) {
                return;
            }
            OffsetEntry entry = state.byOffset.get(offset);
            if (entry == null || entry.state != STATE_PENDING) {
                return;
            }
            entry.state = outcome;
            state.pendingCount--;
            if (outcome == STATE_DONE) {
                advanceWatermarkLocked(state, nowNanos);
            }
            if (state.pendingCount == 0) {
                state.notifyAll();
            }
        }
    }

    private void advanceWatermarkLocked(PartitionState state, long nowNanos) {
        int advanced = 0;
        while (!state.queue.isEmpty() && state.queue.peekFirst().state == STATE_DONE) {
            OffsetEntry done = state.queue.pollFirst();
            state.byOffset.remove(done.offset);
            state.completedNextOffset = done.offset + 1L;
            advanced++;
        }
        if (advanced > 0) {
            state.uncommittedCompletedRecords += advanced;
            totalInFlight.addAndGet(-advanced);
            if (state.firstReadyNanos == 0L && state.completedNextOffset > state.committedNextOffset) {
                state.firstReadyNanos = nowNanos;
            }
        }
    }

    /**
     * Returns ready-to-commit offsets when either batch threshold or commit interval is reached
     * (or unconditionally when {@code forceAll} is {@code true}). Does NOT mark them committed;
     * callers MUST call {@link #confirmCommitted(CommitBatch)} after {@code commitSync} succeeds.
     */
    public CommitBatch snapshotReadyCommits(Collection<TopicPartition> allowedPartitions,
                                            long nowNanos,
                                            boolean forceAll) {
        if (allowedPartitions == null || allowedPartitions.isEmpty()) {
            return CommitBatch.EMPTY;
        }
        long totalReadyRecords = 0L;
        boolean intervalElapsed = false;
        for (TopicPartition tp : allowedPartitions) {
            PartitionState state = partitions.get(tp);
            if (state == null) {
                continue;
            }
            synchronized (state) {
                if (state.completedNextOffset > state.committedNextOffset) {
                    totalReadyRecords += state.uncommittedCompletedRecords;
                    if (state.firstReadyNanos > 0L
                            && (nowNanos - state.firstReadyNanos) >= commitIntervalNanos) {
                        intervalElapsed = true;
                    }
                }
            }
        }
        if (totalReadyRecords == 0L) {
            return CommitBatch.EMPTY;
        }
        if (!forceAll && totalReadyRecords < commitBatchSize && !intervalElapsed) {
            return CommitBatch.EMPTY;
        }
        return collectSnapshot(allowedPartitions);
    }

    private CommitBatch collectSnapshot(Collection<TopicPartition> allowedPartitions) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new LinkedHashMap<>();
        Map<TopicPartition, Long> recordCounts = new HashMap<>();
        long totalRecords = 0L;
        for (TopicPartition tp : allowedPartitions) {
            PartitionState state = partitions.get(tp);
            if (state == null) {
                continue;
            }
            synchronized (state) {
                if (state.completedNextOffset > state.committedNextOffset) {
                    long count = state.uncommittedCompletedRecords;
                    offsets.put(tp, new OffsetAndMetadata(state.completedNextOffset));
                    recordCounts.put(tp, count);
                    totalRecords += count;
                }
            }
        }
        if (offsets.isEmpty()) {
            return CommitBatch.EMPTY;
        }
        return new CommitBatch(offsets, recordCounts, totalRecords);
    }

    /**
     * Confirms a previously snapshotted commit batch after {@code consumer.commitSync} succeeds.
     */
    public void confirmCommitted(CommitBatch batch) {
        if (batch == null || batch.isEmpty()) {
            return;
        }
        long nowNanos = System.nanoTime();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : batch.offsets().entrySet()) {
            TopicPartition tp = entry.getKey();
            PartitionState state = partitions.get(tp);
            if (state == null) {
                continue;
            }
            long committedOffset = entry.getValue().offset();
            long committedRecords = batch.recordCounts().getOrDefault(tp, 0L);
            synchronized (state) {
                if (committedOffset > state.committedNextOffset) {
                    state.committedNextOffset = committedOffset;
                    state.uncommittedCompletedRecords = Math.max(
                            0L, state.uncommittedCompletedRecords - committedRecords);
                    if (state.completedNextOffset <= state.committedNextOffset) {
                        state.firstReadyNanos = 0L;
                    } else {
                        state.firstReadyNanos = nowNanos;
                    }
                }
            }
        }
    }

    /**
     * Pure predicate: true when this partition is not yet marked paused and its uncommitted
     * tracked offset count has reached {@code maxInFlightPerPartition}.
     */
    public boolean shouldPause(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            return !state.paused && state.queue.size() >= maxInFlightPerPartition;
        }
    }

    /**
     * Pure predicate: true when this partition is currently paused and its uncommitted
     * tracked offset count has drained to or below {@code resumeInFlightPerPartition}.
     */
    public boolean shouldResume(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            return state.paused && state.queue.size() <= resumeInFlightPerPartition;
        }
    }

    public void markPaused(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return;
        }
        synchronized (state) {
            if (!state.paused) {
                state.paused = true;
                pausedPartitionCount.incrementAndGet();
            }
        }
    }

    public void markResumed(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return;
        }
        synchronized (state) {
            if (state.paused) {
                state.paused = false;
                pausedPartitionCount.decrementAndGet();
            }
        }
    }

    public boolean isPaused(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return false;
        }
        synchronized (state) {
            return state.paused;
        }
    }

    /**
     * Waits up to {@code drainMillis} for pending worker tasks on the revoked partitions to finish,
     * then snapshots only contiguous completed watermarks ready to commit before revoke completes.
     * Callers MUST invoke {@link #clearPartitions(Collection)} in a {@code finally} block afterwards.
     */
    public CommitBatch drainAndSnapshotForRevoke(Collection<TopicPartition> revokedPartitions,
                                                 long drainMillis) {
        if (revokedPartitions == null || revokedPartitions.isEmpty()) {
            return CommitBatch.EMPTY;
        }
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, drainMillis));
        boolean interrupted = false;
        for (TopicPartition tp : revokedPartitions) {
            PartitionState state = partitions.get(tp);
            if (state == null) {
                continue;
            }
            synchronized (state) {
                while (state.pendingCount > 0) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        break;
                    }
                    long waitMs = TimeUnit.NANOSECONDS.toMillis(remainingNanos);
                    int waitNanos = (int) (remainingNanos - TimeUnit.MILLISECONDS.toNanos(waitMs));
                    try {
                        state.wait(waitMs, waitNanos);
                    } catch (InterruptedException e) {
                        interrupted = true;
                        break;
                    }
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return collectSnapshot(revokedPartitions);
    }

    /**
     * Returns the offset of the head-of-line {@code FAILED} entry for {@code tp}, or {@code -1L}
     * if the head is not failed (or partition is untracked/empty).
     */
    public long findFailedHead(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return -1L;
        }
        synchronized (state) {
            OffsetEntry head = state.queue.peekFirst();
            return (head != null && head.state == STATE_FAILED) ? head.offset : -1L;
        }
    }

    /**
     * Rewinds tracking state for {@code tp} after {@code consumer.seek(tp, failedOffset)} on the
     * consumer poll thread. Clears all queued entries at/after the failed head, decrements
     * {@code totalInFlight}, bumps the partition epoch so stale in-flight worker completions are
     * fenced, clears paused state, and preserves {@code completedNextOffset}/{@code committedNextOffset}.
     */
    public void rewindPartitionAfterSeek(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return;
        }
        synchronized (state) {
            int dropped = state.queue.size();
            if (dropped > 0) {
                totalInFlight.addAndGet(-dropped);
            }
            state.queue.clear();
            state.byOffset.clear();
            state.pendingCount = 0;
            state.epoch = epochSequence.getAndIncrement();
            if (state.paused) {
                state.paused = false;
                pausedPartitionCount.decrementAndGet();
            }
            state.notifyAll();
        }
    }

    /**
     * Drops all tracking state and pause flags for revoked or lost partitions cleanly.
     */
    public void clearPartitions(Collection<TopicPartition> targetPartitions) {
        if (targetPartitions == null || targetPartitions.isEmpty()) {
            return;
        }
        for (TopicPartition tp : targetPartitions) {
            PartitionState removed = partitions.remove(tp);
            if (removed == null) {
                continue;
            }
            synchronized (removed) {
                int remaining = removed.queue.size();
                if (remaining > 0) {
                    totalInFlight.addAndGet(-remaining);
                }
                removed.queue.clear();
                removed.byOffset.clear();
                removed.pendingCount = 0;
                if (removed.paused) {
                    removed.paused = false;
                    pausedPartitionCount.decrementAndGet();
                }
                removed.notifyAll();
            }
        }
    }

    public long totalInFlight() {
        return Math.max(0L, totalInFlight.get());
    }

    public int pausedPartitions() {
        return Math.max(0, pausedPartitionCount.get());
    }

    public int partitionInFlight(TopicPartition tp) {
        PartitionState state = partitions.get(tp);
        if (state == null) {
            return 0;
        }
        synchronized (state) {
            return state.queue.size();
        }
    }

    public int trackedPartitionCount() {
        return partitions.size();
    }

    private PartitionState stateFor(TopicPartition tp) {
        return partitions.computeIfAbsent(tp, ignored -> new PartitionState(epochSequence.getAndIncrement()));
    }

    /**
     * Immutable snapshot of offsets ready to pass to {@code KafkaConsumer.commitSync}.
     */
    public record CommitBatch(Map<TopicPartition, OffsetAndMetadata> offsets,
                              Map<TopicPartition, Long> recordCounts,
                              long recordCount) {
        public static final CommitBatch EMPTY = new CommitBatch(Map.of(), Map.of(), 0L);

        public boolean isEmpty() {
            return offsets.isEmpty();
        }
    }

    private static final class OffsetEntry {
        final long offset;
        byte state = STATE_PENDING;

        OffsetEntry(long offset) {
            this.offset = offset;
        }
    }

    private static final class PartitionState {
        long epoch;
        final ArrayDeque<OffsetEntry> queue = new ArrayDeque<>();
        final HashMap<Long, OffsetEntry> byOffset = new HashMap<>();
        int pendingCount = 0;
        long completedNextOffset = -1L;
        long committedNextOffset = -1L;
        long uncommittedCompletedRecords = 0L;
        long firstReadyNanos = 0L;
        boolean paused = false;

        PartitionState(long epoch) {
            this.epoch = epoch;
        }
    }
}
