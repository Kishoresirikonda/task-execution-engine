package com.taskengine.monitor;

import com.taskengine.task.TaskPriority;

import java.time.Instant;

/**
 * Immutable execution record captured when a task finishes (completed, failed, or cancelled).
 */
public record TaskExecutionRecord(
        long taskId,
        String taskName,
        TaskPriority basePriority,
        TaskPriority effectivePriority,
        String status,
        String workerName,
        Instant submittedAt,
        Instant startedAt,
        Instant finishedAt,
        long durationNanos,
        String errorMessage
) {
    public double durationMillis() {
        return durationNanos / 1_000_000.0;
    }
}
