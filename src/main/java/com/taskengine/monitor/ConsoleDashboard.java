package com.taskengine.monitor;

import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/**
 * Renders a {@link PoolMetrics} snapshot as a readable console dashboard.
 */
public final class ConsoleDashboard {

    private static final DateTimeFormatter TIME_FMT =
            DateTimeFormatter.ofPattern("HH:mm:ss.SSS").withZone(ZoneId.systemDefault());

    private ConsoleDashboard() {
    }

    public static void print(PoolMetrics metrics, boolean includeHistory) {
        System.out.print(format(metrics, includeHistory));
    }

    public static String format(PoolMetrics metrics, boolean includeHistory) {
        StringBuilder sb = new StringBuilder();
        sb.append("+-----------------------------------------------------------------------+\n");
        sb.append(String.format("| TASK EXECUTION ENGINE DASHBOARD   [%s]   state=%-13s |%n",
                TIME_FMT.format(metrics.capturedAt()), metrics.state()));
        sb.append("+-----------------------------------------------------------------------+\n");
        sb.append(String.format("| Workers   : %-6d | Submitted : %-8d | Consistent : %-12s |%n",
                metrics.poolSize(), metrics.submitted(), metrics.isConsistent() ? "YES" : "NO"));
        sb.append(String.format("| Pending   : %-6d | Running   : %-8d | Completed  : %-12d |%n",
                metrics.pending(), metrics.running(), metrics.completed()));
        sb.append(String.format("| Failed    : %-6d | Cancelled : %-8d | Rejected   : %-12d |%n",
                metrics.failed(), metrics.cancelled(), metrics.rejected()));
        sb.append(String.format("| Promoted  : %-6d | Avg (ms)  : %-8.3f | Min / Max  : %.3f / %.3f%n",
                metrics.promoted(), metrics.avgDurationMs(), metrics.minDurationMs(), metrics.maxDurationMs()));
        sb.append("+-----------------------------------------------------------------------+\n");

        if (includeHistory && !metrics.recentRecords().isEmpty()) {
            sb.append("| ID   | Name               | Priority     | Status    | Start        | End          | Dur(ms) | Detail\n");
            sb.append("+------+--------------------+--------------+-----------+--------------+--------------+---------+-------\n");
            for (TaskExecutionRecord r : metrics.recentRecords()) {
                String prio = r.basePriority() == r.effectivePriority()
                        ? r.basePriority().name()
                        : r.basePriority().name() + "->" + r.effectivePriority().name();
                String start = r.startedAt() != null ? TIME_FMT.format(r.startedAt()) : "-";
                String end = r.finishedAt() != null ? TIME_FMT.format(r.finishedAt()) : "-";
                String detail = r.errorMessage() != null ? r.errorMessage() : "";
                sb.append(String.format("| #%-3d | %-18s | %-12s | %-9s | %-12s | %-12s | %7.3f | %s%n",
                        r.taskId(),
                        truncate(r.taskName(), 18),
                        prio,
                        r.status(),
                        start,
                        end,
                        r.durationMillis(),
                        detail));
            }
            sb.append("+-----------------------------------------------------------------------+\n");
        }
        return sb.toString();
    }

    private static String truncate(String text, int maxLen) {
        if (text.length() <= maxLen) {
            return text;
        }
        return text.substring(0, maxLen - 3) + "...";
    }
}
