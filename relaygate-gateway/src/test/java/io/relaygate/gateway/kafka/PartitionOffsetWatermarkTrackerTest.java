package io.relaygate.gateway.kafka;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionOffsetWatermarkTrackerTest {

    @Test
    void validatesConfigurationBounds() {
        assertThatThrownBy(() -> new PartitionOffsetWatermarkTracker(-1, 10, 100, 50))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PartitionOffsetWatermarkTracker(10, 0, 100, 50))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PartitionOffsetWatermarkTracker(10, 10, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PartitionOffsetWatermarkTracker(10, 10, 100, 101))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void outOfOrderCompletionAdvancesOnlyContiguousWatermark() {
        TopicPartition tp = new TopicPartition("rg.bus", 0);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 500, 2000, 500);
        tracker.registerBatch(tp, List.of(0L, 1L, 2L, 3L, 4L));

        assertThat(tracker.totalInFlight()).isEqualTo(5L);

        tracker.markDone(tp, 2L);
        tracker.markDone(tp, 4L);
        tracker.markDone(tp, 1L);
        assertThat(tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true).isEmpty()).isTrue();
        assertThat(tracker.totalInFlight()).isEqualTo(5L);

        // Completing offset 0 unblocks contiguous 0, 1, 2 -> next offset is 3
        tracker.markDone(tp, 0L);
        assertThat(tracker.totalInFlight()).isEqualTo(2L);
        PartitionOffsetWatermarkTracker.CommitBatch batch1 =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(batch1.offsets().get(tp).offset()).isEqualTo(3L);
        assertThat(batch1.recordCount()).isEqualTo(3L);
        tracker.confirmCommitted(batch1);

        // No further progress -> EMPTY
        assertThat(tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true).isEmpty()).isTrue();

        // Completing offset 3 unblocks 3, 4 -> next offset is 5
        tracker.markDone(tp, 3L);
        assertThat(tracker.totalInFlight()).isZero();
        PartitionOffsetWatermarkTracker.CommitBatch batch2 =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(batch2.offsets().get(tp).offset()).isEqualTo(5L);
        assertThat(batch2.recordCount()).isEqualTo(2L);
    }

    @Test
    void singleFailureStrictlyHaltsWatermarkAdvancement() {
        TopicPartition tp = new TopicPartition("rg.inst.0", 1);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(10, 1, 100, 50);
        tracker.registerBatch(tp, List.of(10L, 11L, 12L, 13L, 14L));

        tracker.markDone(tp, 10L);
        tracker.markFailed(tp, 11L);
        tracker.markDone(tp, 12L);
        tracker.markDone(tp, 13L);
        tracker.markDone(tp, 14L);

        // Even though 12..14 finished, watermark MUST stop at 11 (offset 10 + 1)
        PartitionOffsetWatermarkTracker.CommitBatch batch =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(batch.offsets().get(tp).offset()).isEqualTo(11L);
        assertThat(batch.recordCount()).isEqualTo(1L);
        tracker.confirmCommitted(batch);

        // Subsequent attempts must NEVER advance past failed offset 11
        tracker.markDone(tp, 11L); // ignored after FAILED within same epoch
        assertThat(tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true).isEmpty()).isTrue();
        assertThat(tracker.partitionInFlight(tp)).isEqualTo(4);
    }

    @Test
    void findFailedHeadAndRewindAfterSeekFenceStaleWorkersAndPreserveCommittedWatermark() {
        TopicPartition tp = new TopicPartition("rg.inst.0", 2);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 500, 4, 2);
        long epoch1 = tracker.registerBatch(tp, List.of(0L, 1L, 2L, 3L));
        tracker.markPaused(tp);

        // No failed head yet
        assertThat(tracker.findFailedHead(tp)).isEqualTo(-1L);

        tracker.markDone(tp, epoch1, 0L);
        tracker.markFailed(tp, epoch1, 1L);
        tracker.markDone(tp, epoch1, 2L);
        // offset 3 stays PENDING (in-flight worker from epoch1)

        // Flush completed prefix (offset 0 -> next=1)
        PartitionOffsetWatermarkTracker.CommitBatch preSeek =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(preSeek.offsets().get(tp).offset()).isEqualTo(1L);
        tracker.confirmCommitted(preSeek);

        assertThat(tracker.findFailedHead(tp)).isEqualTo(1L);
        assertThat(tracker.totalInFlight()).isEqualTo(3L);

        tracker.rewindPartitionAfterSeek(tp);
        assertThat(tracker.findFailedHead(tp)).isEqualTo(-1L);
        assertThat(tracker.totalInFlight()).isZero();
        assertThat(tracker.pausedPartitions()).isZero();
        assertThat(tracker.isPaused(tp)).isFalse();

        // Re-poll from failedOffset=1 gets new epoch; stale epoch1 completion for offset 3 is fenced
        long epoch2 = tracker.registerBatch(tp, List.of(1L, 2L, 3L));
        assertThat(epoch2).isNotEqualTo(epoch1);
        tracker.markDone(tp, epoch1, 3L);
        assertThat(tracker.partitionInFlight(tp)).isEqualTo(3);

        // Completing re-polled 1, 2, 3 advances watermark cleanly to 4
        tracker.markDone(tp, epoch2, 1L);
        tracker.markDone(tp, epoch2, 2L);
        tracker.markDone(tp, epoch2, 3L);
        PartitionOffsetWatermarkTracker.CommitBatch afterRetry =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(afterRetry.offsets().get(tp).offset()).isEqualTo(4L);
        assertThat(afterRetry.recordCount()).isEqualTo(3L);
        assertThat(tracker.totalInFlight()).isZero();
    }

    @Test
    void nonContiguousOffsetsAdvanceAccurately() {
        TopicPartition tp = new TopicPartition("rg.bus", 2);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 100, 100, 50);
        tracker.registerBatch(tp, List.of(100L, 102L, 105L));

        tracker.markDone(tp, 102L);
        assertThat(tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true).isEmpty()).isTrue();

        tracker.markDone(tp, 100L);
        PartitionOffsetWatermarkTracker.CommitBatch b1 =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(b1.offsets().get(tp).offset()).isEqualTo(103L);
        assertThat(b1.recordCount()).isEqualTo(2L);
        tracker.confirmCommitted(b1);

        tracker.markDone(tp, 105L);
        PartitionOffsetWatermarkTracker.CommitBatch b2 =
                tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
        assertThat(b2.offsets().get(tp).offset()).isEqualTo(106L);
        assertThat(b2.recordCount()).isEqualTo(1L);
    }

    @Test
    void batchThresholdAndIntervalControlFlushAndUnconfirmedRetainsState() {
        TopicPartition tp = new TopicPartition("rg.bus", 0);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 3, 100, 50);
        tracker.registerBatch(tp, List.of(0L, 1L, 2L, 3L));

        long t0 = System.nanoTime();
        tracker.markDone(tp, 0L);
        tracker.markDone(tp, 1L);

        // Below batch size (2 < 3) and before 100ms interval -> EMPTY
        assertThat(tracker.snapshotReadyCommits(List.of(tp), t0 + TimeUnit.MILLISECONDS.toNanos(50), false).isEmpty())
                .isTrue();

        // After interval elapses -> ready!
        PartitionOffsetWatermarkTracker.CommitBatch intervalBatch =
                tracker.snapshotReadyCommits(List.of(tp), t0 + TimeUnit.MILLISECONDS.toNanos(110), false);
        assertThat(intervalBatch.offsets().get(tp).offset()).isEqualTo(2L);
        assertThat(intervalBatch.recordCount()).isEqualTo(2L);

        // Simulate commitSync failure (do NOT call confirmCommitted); next record completes -> total = 3
        tracker.markDone(tp, 2L);
        PartitionOffsetWatermarkTracker.CommitBatch retryBatch =
                tracker.snapshotReadyCommits(List.of(tp), t0 + TimeUnit.MILLISECONDS.toNanos(115), false);
        assertThat(retryBatch.offsets().get(tp).offset()).isEqualTo(3L);
        assertThat(retryBatch.recordCount()).isEqualTo(3L);
        tracker.confirmCommitted(retryBatch);

        assertThat(tracker.snapshotReadyCommits(List.of(tp), t0 + TimeUnit.SECONDS.toNanos(1), false).isEmpty())
                .isTrue();
    }

    @Test
    void highAndLowWatermarkBackpressureBoundsMemoryEvenWithHeadOfLineFailure() {
        TopicPartition tp = new TopicPartition("rg.bus", 3);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 500, 4, 2);
        tracker.registerBatch(tp, List.of(0L, 1L, 2L, 3L));

        assertThat(tracker.shouldPause(tp)).isTrue();
        tracker.markPaused(tp);
        assertThat(tracker.pausedPartitions()).isEqualTo(1);
        assertThat(tracker.shouldPause(tp)).isFalse();

        // Failure at head keeps all 4 uncommitted entries -> must NOT resume
        tracker.markFailed(tp, 0L);
        tracker.markDone(tp, 1L);
        tracker.markDone(tp, 2L);
        tracker.markDone(tp, 3L);
        assertThat(tracker.partitionInFlight(tp)).isEqualTo(4);
        assertThat(tracker.shouldResume(tp)).isFalse();

        // Clear & normal drain test
        tracker.clearPartitions(List.of(tp));
        assertThat(tracker.pausedPartitions()).isZero();
        assertThat(tracker.totalInFlight()).isZero();

        tracker.registerBatch(tp, List.of(10L, 11L, 12L, 13L));
        tracker.markPaused(tp);
        tracker.markDone(tp, 10L);
        assertThat(tracker.shouldResume(tp)).isFalse(); // 3 remaining > 2
        tracker.markDone(tp, 11L);
        assertThat(tracker.shouldResume(tp)).isTrue(); // 2 remaining <= 2
        tracker.markResumed(tp);
        assertThat(tracker.pausedPartitions()).isZero();
    }

    @Test
    void rebalanceRevokeDrainsPendingAndEpochRejectsStaleWorkerCompletions() throws Exception {
        TopicPartition tp = new TopicPartition("rg.inst.0", 0);
        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(100, 500, 100, 50);
        long epoch1 = tracker.registerBatch(tp, List.of(0L, 1L, 2L));
        tracker.markPaused(tp);
        tracker.markDone(tp, epoch1, 0L);

        ExecutorService worker = Executors.newSingleThreadExecutor();
        try {
            worker.submit(() -> {
                try {
                    Thread.sleep(25);
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
                tracker.markDone(tp, epoch1, 1L);
                tracker.markDone(tp, epoch1, 2L);
            });

            PartitionOffsetWatermarkTracker.CommitBatch revokeBatch =
                    tracker.drainAndSnapshotForRevoke(List.of(tp), 500);
            assertThat(revokeBatch.offsets().get(tp).offset()).isEqualTo(3L);
            assertThat(revokeBatch.recordCount()).isEqualTo(3L);

            tracker.clearPartitions(List.of(tp));
            assertThat(tracker.trackedPartitionCount()).isZero();
            assertThat(tracker.totalInFlight()).isZero();
            assertThat(tracker.pausedPartitions()).isZero();

            // Re-assigned partition gets new epoch; late completion with epoch1 must be ignored
            long epoch2 = tracker.registerBatch(tp, List.of(0L, 1L));
            assertThat(epoch2).isNotEqualTo(epoch1);
            tracker.markDone(tp, epoch1, 0L);
            assertThat(tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true).isEmpty()).isTrue();
            assertThat(tracker.partitionInFlight(tp)).isEqualTo(2);

            tracker.markDone(tp, epoch2, 0L);
            PartitionOffsetWatermarkTracker.CommitBatch newBatch =
                    tracker.snapshotReadyCommits(List.of(tp), System.nanoTime(), true);
            assertThat(newBatch.offsets().get(tp).offset()).isEqualTo(1L);
        } finally {
            worker.shutdownNow();
        }
    }

    @Test
    void concurrentStressAcrossMultiplePartitionsMaintainsStrictMonotonicWatermarks() throws Exception {
        int partitionCount = 8;
        int recordsPerPartition = 4_000;
        int batchSize = 100;

        PartitionOffsetWatermarkTracker tracker = new PartitionOffsetWatermarkTracker(5, 250, 1000, 300);
        List<TopicPartition> tps = new ArrayList<>();
        for (int p = 0; p < partitionCount; p++) {
            tps.add(new TopicPartition("rg.stress", p));
        }

        ConcurrentHashMap<TopicPartition, Long> committed = new ConcurrentHashMap<>();
        AtomicLong totalCommittedRecords = new AtomicLong();
        AtomicBoolean doneDispatching = new AtomicBoolean(false);
        ExecutorService workers = Executors.newFixedThreadPool(8);
        CountDownLatch allTasksDone = new CountDownLatch(partitionCount * recordsPerPartition);

        Thread committer = new Thread(() -> {
            while (!doneDispatching.get() || tracker.totalInFlight() > 0
                    || !tracker.snapshotReadyCommits(tps, System.nanoTime(), true).isEmpty()) {
                PartitionOffsetWatermarkTracker.CommitBatch batch =
                        tracker.snapshotReadyCommits(tps, System.nanoTime(), false);
                if (batch.isEmpty() && allTasksDone.getCount() == 0) {
                    batch = tracker.snapshotReadyCommits(tps, System.nanoTime(), true);
                }
                if (!batch.isEmpty()) {
                    batch.offsets().forEach((tp, meta) -> {
                        long prev = committed.getOrDefault(tp, -1L);
                        assertThat(meta.offset()).isGreaterThan(prev);
                        committed.put(tp, meta.offset());
                    });
                    totalCommittedRecords.addAndGet(batch.recordCount());
                    tracker.confirmCommitted(batch);
                } else {
                    Thread.onSpinWait();
                }
            }
        });
        committer.start();

        Random rng = new Random(42);
        for (long base = 0; base < recordsPerPartition; base += batchSize) {
            for (TopicPartition tp : tps) {
                List<Long> offsets = new ArrayList<>(batchSize);
                for (int i = 0; i < batchSize; i++) {
                    offsets.add(base + i);
                }
                long epoch = tracker.registerBatch(tp, offsets);
                List<Long> shuffled = new ArrayList<>(offsets);
                Collections.shuffle(shuffled, rng);
                for (long offset : shuffled) {
                    workers.execute(() -> {
                        tracker.markDone(tp, epoch, offset);
                        allTasksDone.countDown();
                    });
                }
            }
        }
        assertThat(allTasksDone.await(15, TimeUnit.SECONDS)).isTrue();
        doneDispatching.set(true);
        committer.join(10_000);
        workers.shutdownNow();

        assertThat(committer.isAlive()).isFalse();
        assertThat(tracker.totalInFlight()).isZero();
        assertThat(tracker.pausedPartitions()).isZero();
        assertThat(totalCommittedRecords.get()).isEqualTo((long) partitionCount * recordsPerPartition);
        for (TopicPartition tp : tps) {
            assertThat(committed.get(tp)).isEqualTo((long) recordsPerPartition);
        }
    }
}
