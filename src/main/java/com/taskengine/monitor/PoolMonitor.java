package com.taskengine.monitor;

import com.taskengine.task.TaskPriority;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.function.LongSupplier;

/**
 * Thread-safe monitoring hub that guarantees consistent point-in-time metrics snapshots.
 *
 * <p><b>Why synchronize instead of separate AtomicLongs?</b>
 * Individual {@code AtomicLong}s are each thread-safe, yet reading five of them one by one
 * lets a task transition from {@code pending -> running -> completed} in between reads,
 * producing impossible totals (for example, {@code pending + running + completed > submitted}).
 * Guarding every state transition and {@link #snapshot(PoolState)} with the same monitor lock
 * makes every state transition and every read atomic together.</p>
 */
public final class PoolMonitor {

    private final int poolSize;
    private final int maxRecentRecords;
    private final LongSupplier promotedSupplier;

    // All mutable fields below are guarded by 'this'.
    private long submitted;
    private long pending;
    private long running;
    private long completed;
    private long failed;
    private long cancelled;
    private long rejected;

    private long timedTaskCount;
    private long totalDurationNanos;
    private long minDurationNanos = Long.MAX_VALUE;
    private long maxDurationNanos;

    private final Deque<TaskExecutionRecord> recentRecords;

    public PoolMonitor(int poolSize, int maxRecentRecords, LongSupplier promotedSupplier) {
        this.poolSize = poolSize;
        this.maxRecentRecords = Math.max(0, maxRecentRecords);
        this.promotedSupplier = promotedSupplier;
        this.recentRecords = new ArrayDeque<>(this.maxRecentRecords);
    }

    public synchronized void onSubmitted() {
        submitted++;
        pending++;
    }

    public synchronized void onRejected() {
        rejected++;
    }

    public synchronized void onStarted() {
        pending--;
        running++;
    }

    public synchronized void onCompleted(
            long taskId,
            String taskName,
            TaskPriority basePriority,
            TaskPriority effectivePriority,
            String workerName,
            Instant submittedAt,
            Instant startedAt,
            Instant finishedAt,
            long durationNanos) {
        running--;
        completed++;
        recordDuration(durationNanos);
        addRecord(new TaskExecutionRecord(
                taskId, taskName, basePriority, effectivePriority,
                "COMPLETED", workerName, submittedAt, startedAt, finishedAt, durationNanos, null));
    }

    public synchronized void onFailed(
            long taskId,
            String taskName,
            TaskPriority basePriority,
            TaskPriority effectivePriority,
            String workerName,
            Instant submittedAt,
            Instant startedAt,
            Instant finishedAt,
            long durationNanos,
            Throwable error) {
        running--;
        failed++;
        recordDuration(durationNanos);
        String message = error.getClass().getSimpleName()
                + (error.getMessage() != null ? ": " + error.getMessage() : "");
        addRecord(new TaskExecutionRecord(
                taskId, taskName, basePriority, effectivePriority,
                "FAILED", workerName, submittedAt, startedAt, finishedAt, durationNanos, message));
    }

    public synchronized void onCancelled(
            long taskId,
            String taskName,
            TaskPriority basePriority,
            TaskPriority effectivePriority,
            Instant submittedAt) {
        pending--;
        cancelled++;
        addRecord(new TaskExecutionRecord(
                taskId, taskName, basePriority, effectivePriority,
                "CANCELLED", "-", submittedAt, null, Instant.now(), 0L, "Cancelled before execution"));
    }

    private void recordDuration(long durationNanos) {
        long safeDuration = Math.max(0L, durationNanos);
        timedTaskCount++;
        totalDurationNanos += safeDuration;
        if (safeDuration < minDurationNanos) {
            minDurationNanos = safeDuration;
        }
        if (safeDuration > maxDurationNanos) {
            maxDurationNanos = safeDuration;
        }
    }

    private void addRecord(TaskExecutionRecord record) {
        if (maxRecentRecords == 0) {
            return;
        }
        if (recentRecords.size() == maxRecentRecords) {
            recentRecords.removeFirst();
        }
        recentRecords.addLast(record);
    }

    /** Captures a single atomic, internally consistent snapshot of all counters and recent tasks. */
    public synchronized PoolMetrics snapshot(PoolState state) {
        double avgMs = timedTaskCount == 0 ? 0.0 : (totalDurationNanos / (double) timedTaskCount) / 1_000_000.0;
        double minMs = timedTaskCount == 0 ? 0.0 : minDurationNanos / 1_000_000.0;
        double maxMs = timedTaskCount == 0 ? 0.0 : maxDurationNanos / 1_000_000.0;
        return new PoolMetrics(
                Instant.now(),
                state,
                poolSize,
                submitted,
                pending,
                running,
                completed,
                failed,
                cancelled,
                rejected,
                promotedSupplier.getAsLong(),
                avgMs,
                minMs,
                maxMs,
                List.copyOf(recentRecords));
    }
}
