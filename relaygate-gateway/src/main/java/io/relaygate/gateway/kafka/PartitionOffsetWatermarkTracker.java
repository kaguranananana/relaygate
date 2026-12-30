package io.relaygate.gateway.kafka;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe, per-partition sliding offset watermark tracker for at-least-once batched commits.
 * Uses fine-grained per-partition locking, epoch fencing across rebalances/seeks, and two-phase
 * snapshot/confirm commits so offsets never advance past pending or failed records.
 */
public class PartitionOffsetWatermarkTracker {

    private static final byte STATE_PENDING = 0, STATE_DONE = 1, STATE_FAILED = 2;

    private final long commitIntervalNanos;
    private final int commitBatchSize;
    private final int maxInFlightPerPartition;
    private final int resumeInFlightPerPartition;

    private final ConcurrentHashMap<TopicPartition, PartitionState> partitions = new ConcurrentHashMap<>();
    private final AtomicLong epochSequence = new AtomicLong(1L);
    private final AtomicLong totalInFlight = new AtomicLong(0L);
    private final AtomicInteger pausedPartitionCount = new AtomicInteger(0);

    public PartitionOffsetWatermarkTracker(long commitIntervalMillis, int commitBatchSize,
                                           int maxInFlightPerPartition, int resumeInFlightPerPartition) {
        if (commitIntervalMillis < 0L) throw new IllegalArgumentException("commitIntervalMillis must be >= 0");
        if (commitBatchSize < 1) throw new IllegalArgumentException("commitBatchSize must be >= 1");
        if (maxInFlightPerPartition < 1) throw new IllegalArgumentException("maxInFlightPerPartition must be >= 1");
        if (resumeInFlightPerPartition < 0 || resumeInFlightPerPartition > maxInFlightPerPartition) {
            throw new IllegalArgumentException("resumeInFlightPerPartition must be in [0, maxInFlightPerPartition]");
        }
        this.commitIntervalNanos = TimeUnit.MILLISECONDS.toNanos(commitIntervalMillis);
        this.commitBatchSize = commitBatchSize;
        this.maxInFlightPerPartition = maxInFlightPerPartition;
        this.resumeInFlightPerPartition = resumeInFlightPerPartition;
    }

    public long registerBatch(TopicPartition tp, List<Long> offsets) {
        PartitionState state = partitions.computeIfAbsent(tp, ignored -> new PartitionState(epochSequence.getAndIncrement()));
        if (offsets == null || offsets.isEmpty()) return state.epoch;
        synchronized (state) {
            int added = 0;
            for (Long raw : offsets) {
                if (raw == null || state.byOffset.containsKey(raw) || (state.committedNextOffset >= 0L && raw < state.committedNextOffset)) continue;
                OffsetEntry entry = new OffsetEntry(raw);
                state.queue.addLast(entry);
                state.byOffset.put(raw, entry);
                state.pendingCount++;
                added++;
            }
            if (added > 0) totalInFlight.addAndGet(added);
            return state.epoch;
        }
    }

    public void markDone(TopicPartition tp, long offset) { markOutcome(tp, -1L, offset, STATE_DONE); }
    public void markDone(TopicPartition tp, long epoch, long offset) { markOutcome(tp, epoch, offset, STATE_DONE); }
    public void markFailed(TopicPartition tp, long offset) { markOutcome(tp, -1L, offset, STATE_FAILED); }
    public void markFailed(TopicPartition tp, long epoch, long offset) { markOutcome(tp, epoch, offset, STATE_FAILED); }

    private void markOutcome(TopicPartition tp, long epoch, long offset, byte outcome) {
        PartitionState state = partitions.get(tp);
        if (state == null) return;
        long nowNanos = System.nanoTime();
        synchronized (state) {
            if (epoch >= 0L && state.epoch != epoch) return;
            OffsetEntry entry = state.byOffset.get(offset);
            if (entry == null || entry.state != STATE_PENDING) return;
            entry.state = outcome;
            state.pendingCount--;
            if (outcome == STATE_DONE) {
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
            if (state.pendingCount == 0) state.notifyAll();
        }
    }

    public CommitBatch snapshotReadyCommits(Collection<TopicPartition> allowed, long nowNanos, boolean forceAll) {
        if (allowed == null || allowed.isEmpty()) return CommitBatch.EMPTY;
        long ready = 0L;
        boolean elapsed = false;
        for (TopicPartition tp : allowed) {
            PartitionState s = partitions.get(tp);
            if (s == null) continue;
            synchronized (s) {
                if (s.completedNextOffset > s.committedNextOffset) {
                    ready += s.uncommittedCompletedRecords;
                    if (s.firstReadyNanos > 0L && (nowNanos - s.firstReadyNanos) >= commitIntervalNanos) elapsed = true;
                }
            }
        }
        return (ready == 0L || (!forceAll && ready < commitBatchSize && !elapsed)) ? CommitBatch.EMPTY : collectSnapshot(allowed);
    }

    private CommitBatch collectSnapshot(Collection<TopicPartition> allowed) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new LinkedHashMap<>();
        Map<TopicPartition, Long> counts = new HashMap<>();
        long total = 0L;
        for (TopicPartition tp : allowed) {
            PartitionState s = partitions.get(tp);
            if (s == null) continue;
            synchronized (s) {
                if (s.completedNextOffset > s.committedNextOffset) {
                    offsets.put(tp, new OffsetAndMetadata(s.completedNextOffset));
                    counts.put(tp, s.uncommittedCompletedRecords);
                    total += s.uncommittedCompletedRecords;
                }
            }
        }
        return offsets.isEmpty() ? CommitBatch.EMPTY : new CommitBatch(offsets, counts, total);
    }

    public void confirmCommitted(CommitBatch batch) {
        if (batch == null || batch.isEmpty()) return;
        long nowNanos = System.nanoTime();
        batch.offsets().forEach((tp, meta) -> {
            PartitionState s = partitions.get(tp);
            if (s == null) return;
            long committedRecords = batch.recordCounts().getOrDefault(tp, 0L);
            synchronized (s) {
                if (meta.offset() > s.committedNextOffset) {
                    s.committedNextOffset = meta.offset();
                    s.uncommittedCompletedRecords = Math.max(0L, s.uncommittedCompletedRecords - committedRecords);
                    s.firstReadyNanos = (s.completedNextOffset <= s.committedNextOffset) ? 0L : nowNanos;
                }
            }
        });
    }

    public boolean shouldPause(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return false;
        synchronized (s) { return !s.paused && s.queue.size() >= maxInFlightPerPartition; }
    }

    public boolean shouldResume(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return false;
        synchronized (s) { return s.paused && s.queue.size() <= resumeInFlightPerPartition; }
    }

    public void markPaused(TopicPartition tp) { setPaused(tp, true); }
    public void markResumed(TopicPartition tp) { setPaused(tp, false); }

    private void setPaused(TopicPartition tp, boolean paused) {
        PartitionState s = partitions.get(tp);
        if (s == null) return;
        synchronized (s) {
            if (s.paused != paused) {
                s.paused = paused;
                if (paused) pausedPartitionCount.incrementAndGet();
                else pausedPartitionCount.decrementAndGet();
            }
        }
    }

    public boolean isPaused(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return false;
        synchronized (s) { return s.paused; }
    }

    public CommitBatch drainAndSnapshotForRevoke(Collection<TopicPartition> revoked, long drainMillis) {
        if (revoked == null || revoked.isEmpty()) return CommitBatch.EMPTY;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.max(0L, drainMillis));
        boolean interrupted = false;
        for (TopicPartition tp : revoked) {
            PartitionState s = partitions.get(tp);
            if (s == null) continue;
            synchronized (s) {
                while (s.pendingCount > 0) {
                    long rem = deadline - System.nanoTime();
                    if (rem <= 0L) break;
                    long ms = TimeUnit.NANOSECONDS.toMillis(rem);
                    try { s.wait(ms, (int) (rem - TimeUnit.MILLISECONDS.toNanos(ms))); }
                    catch (InterruptedException e) { interrupted = true; break; }
                }
            }
            if (interrupted) { Thread.currentThread().interrupt(); break; }
        }
        return collectSnapshot(revoked);
    }

    public long findFailedHead(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return -1L;
        synchronized (s) {
            OffsetEntry head = s.queue.peekFirst();
            return (head != null && head.state == STATE_FAILED) ? head.offset : -1L;
        }
    }

    public void rewindPartitionAfterSeek(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return;
        resetLocked(s, true);
    }

    public void clearPartitions(Collection<TopicPartition> targets) {
        if (targets == null || targets.isEmpty()) return;
        for (TopicPartition tp : targets) {
            PartitionState removed = partitions.remove(tp);
            if (removed != null) resetLocked(removed, false);
        }
    }

    private void resetLocked(PartitionState s, boolean bumpEpoch) {
        synchronized (s) {
            if (!s.queue.isEmpty()) totalInFlight.addAndGet(-s.queue.size());
            s.queue.clear();
            s.byOffset.clear();
            s.pendingCount = 0;
            if (bumpEpoch) s.epoch = epochSequence.getAndIncrement();
            if (s.paused) { s.paused = false; pausedPartitionCount.decrementAndGet(); }
            s.notifyAll();
        }
    }

    public long totalInFlight() { return Math.max(0L, totalInFlight.get()); }
    public int pausedPartitions() { return Math.max(0, pausedPartitionCount.get()); }
    public int trackedPartitionCount() { return partitions.size(); }
    public int partitionInFlight(TopicPartition tp) {
        PartitionState s = partitions.get(tp);
        if (s == null) return 0;
        synchronized (s) { return s.queue.size(); }
    }

    public record CommitBatch(Map<TopicPartition, OffsetAndMetadata> offsets,
                              Map<TopicPartition, Long> recordCounts, long recordCount) {
        public static final CommitBatch EMPTY = new CommitBatch(Map.of(), Map.of(), 0L);
        public boolean isEmpty() { return offsets.isEmpty(); }
    }

    private static final class OffsetEntry {
        final long offset;
        byte state = STATE_PENDING;
        OffsetEntry(long offset) { this.offset = offset; }
    }

    private static final class PartitionState {
        long epoch;
        final ArrayDeque<OffsetEntry> queue = new ArrayDeque<>();
        final HashMap<Long, OffsetEntry> byOffset = new HashMap<>();
        int pendingCount = 0;
        long completedNextOffset = -1L, committedNextOffset = -1L, uncommittedCompletedRecords = 0L, firstReadyNanos = 0L;
        boolean paused = false;
        PartitionState(long epoch) { this.epoch = epoch; }
    }
}
