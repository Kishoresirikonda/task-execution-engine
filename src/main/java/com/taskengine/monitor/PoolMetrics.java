package com.taskengine.monitor;

import java.time.Instant;
import java.util.List;

/**
 * Point-in-time, internally consistent snapshot of pool metrics.
 *
 * <p>All counters are captured under a single monitor lock, so the invariant
 * {@code submitted == pending + running + completed + failed + cancelled}
 * always holds for every snapshot.</p>
 */
public record PoolMetrics(
        Instant capturedAt,
        PoolState state,
        int poolSize,
        long submitted,
        long pending,
        long running,
        long completed,
        long failed,
        long cancelled,
        long rejected,
        long promoted,
        double avgDurationMs,
        double minDurationMs,
        double maxDurationMs,
        List<TaskExecutionRecord> recentRecords
) {
    /** Verifies the accounting invariant across all accepted task states. */
    public boolean isConsistent() {
        return submitted == pending + running + completed + failed + cancelled
                && pending >= 0
                && running >= 0;
    }
}
