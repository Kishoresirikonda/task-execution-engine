package com.taskengine.pool;

import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;

/**
 * Immutable queue entry wrapping a {@link Task} with its scheduling metadata.
 *
 * <p><b>Comparable vs Comparator:</b>
 * This class implements {@link Comparable} to define its natural ordering
 * (real tasks before poison pills, higher effective priority first, then FIFO
 * by {@code sequenceNumber}). It also exposes {@link #PRIORITY_FIFO_COMPARATOR}
 * to show how an external {@link Comparator} can be supplied to a
 * {@link java.util.concurrent.PriorityBlockingQueue} without coupling the queue
 * to a single fixed ordering.</p>
 *
 * <p><b>Overflow prevention:</b>
 * Comparisons use {@link Integer#compare(int, int)} and {@link Long#compare(long, long)}
 * instead of subtraction ({@code a - b}), which silently overflows for extreme values
 * and breaks transitivity of the sort order.</p>
 *
 * <p><b>Immutability & heap safety:</b>
 * Every field is {@code final}. When starvation-prevention aging promotes a task,
 * {@link #withEffectivePriority(TaskPriority)} returns a new instance that is
 * re-inserted into the queue, so the priority queue's heap invariant is never violated.</p>
 */
public final class ScheduledTask implements Comparable<ScheduledTask> {

    /**
     * Explicit ordering strategy passed to {@link java.util.concurrent.PriorityBlockingQueue}:
     * <ol>
     *   <li>Real tasks always precede poison pills so shutdown drains all queued work.</li>
     *   <li>Higher effective priority runs first.</li>
     *   <li>Ties are broken by ascending {@code sequenceNumber} (FIFO).</li>
     * </ol>
     */
    public static final Comparator<ScheduledTask> PRIORITY_FIFO_COMPARATOR = (a, b) -> {
        if (a.poisonPill != b.poisonPill) {
            return a.poisonPill ? 1 : -1;
        }
        int priorityCmp = Integer.compare(b.effectivePriority.getLevel(), a.effectivePriority.getLevel());
        if (priorityCmp != 0) {
            return priorityCmp;
        }
        return Long.compare(a.sequenceNumber, b.sequenceNumber);
    };

    private final long taskId;
    private final Task task;
    private final TaskPriority basePriority;
    private final TaskPriority effectivePriority;
    private final long sequenceNumber;
    private final long enqueueTimeNanos;
    private final Instant submittedAt;
    private final boolean poisonPill;

    private ScheduledTask(
            long taskId,
            Task task,
            TaskPriority basePriority,
            TaskPriority effectivePriority,
            long sequenceNumber,
            long enqueueTimeNanos,
            Instant submittedAt,
            boolean poisonPill) {
        this.taskId = taskId;
        this.task = task;
        this.basePriority = basePriority;
        this.effectivePriority = effectivePriority;
        this.sequenceNumber = sequenceNumber;
        this.enqueueTimeNanos = enqueueTimeNanos;
        this.submittedAt = submittedAt;
        this.poisonPill = poisonPill;
    }

    /** Creates a normal task entry with initial effective priority equal to {@code priority}. */
    public static ScheduledTask of(Task task, TaskPriority priority, long sequenceNumber, long enqueueTimeNanos) {
        return of(sequenceNumber + 1, task, priority, sequenceNumber, enqueueTimeNanos, Instant.now());
    }

    /** Creates a normal task entry with an explicit unique ID and submission timestamp. */
    public static ScheduledTask of(
            long taskId,
            Task task,
            TaskPriority priority,
            long sequenceNumber,
            long enqueueTimeNanos,
            Instant submittedAt) {
        Objects.requireNonNull(task, "task must not be null");
        Objects.requireNonNull(priority, "priority must not be null");
        Objects.requireNonNull(submittedAt, "submittedAt must not be null");
        return new ScheduledTask(taskId, task, priority, priority, sequenceNumber, enqueueTimeNanos, submittedAt, false);
    }

    /** Creates a shutdown sentinel that always sorts behind every real task. */
    public static ScheduledTask poisonPill(Task poisonPillTask, long sequenceNumber, long enqueueTimeNanos) {
        Objects.requireNonNull(poisonPillTask, "poisonPillTask must not be null");
        return new ScheduledTask(-1L, poisonPillTask, TaskPriority.LOW, TaskPriority.LOW, sequenceNumber, enqueueTimeNanos, Instant.now(), true);
    }

    /** Returns a copy with a promoted effective priority, preserving original ID, FIFO order, and timestamps. */
    public ScheduledTask withEffectivePriority(TaskPriority newEffectivePriority) {
        Objects.requireNonNull(newEffectivePriority, "newEffectivePriority must not be null");
        if (poisonPill) {
            return this;
        }
        return new ScheduledTask(taskId, task, basePriority, newEffectivePriority, sequenceNumber, enqueueTimeNanos, submittedAt, false);
    }

    public long getTaskId() {
        return taskId;
    }

    public Task getTask() {
        return task;
    }

    public TaskPriority getBasePriority() {
        return basePriority;
    }

    public TaskPriority getEffectivePriority() {
        return effectivePriority;
    }

    public long getSequenceNumber() {
        return sequenceNumber;
    }

    public long getEnqueueTimeNanos() {
        return enqueueTimeNanos;
    }

    public Instant getSubmittedAt() {
        return submittedAt;
    }

    public boolean isPoisonPill() {
        return poisonPill;
    }

    @Override
    public int compareTo(ScheduledTask other) {
        return PRIORITY_FIFO_COMPARATOR.compare(this, other);
    }

    @Override
    public String toString() {
        if (poisonPill) {
            return "ScheduledTask[POISON_PILL, seq=" + sequenceNumber + "]";
        }
        String prio = effectivePriority == basePriority
                ? effectivePriority.name()
                : basePriority.name() + "->" + effectivePriority.name();
        return "ScheduledTask['" + task.getName() + "', priority=" + prio + ", seq=" + sequenceNumber + "]";
    }
}
