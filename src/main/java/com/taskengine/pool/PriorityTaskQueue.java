package com.taskengine.pool;

import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.PriorityBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe priority queue backed by {@link PriorityBlockingQueue}.
 *
 * <p><b>Ordering guarantees:</b>
 * <ul>
 *   <li>Higher {@link TaskPriority} tasks are dequeued before lower priority tasks.</li>
 *   <li>Tasks with the same priority are dequeued in FIFO order via a monotonic {@code long} sequence number.</li>
 *   <li>Shutdown poison pills always sort behind every real task.</li>
 * </ul>
 *
 * <p><b>Starvation prevention (priority aging):</b>
 * When a positive {@code agingInterval} is configured, before dequeuing a task the queue
 * checks for waiting {@code LOW} or {@code MEDIUM} tasks whose wait time has crossed one
 * or more aging intervals. Each elapsed interval promotes the task by one tier
 * ({@code LOW -> MEDIUM -> HIGH}). Because {@link ScheduledTask} is immutable, promoted
 * entries are removed and re-inserted with their original {@code sequenceNumber} and
 * {@code enqueueTimeNanos}, preserving both heap invariants and FIFO fairness among aged tasks.</p>
 *
 * <p><b>Why the extra ReentrantLock?</b>
 * {@link PriorityBlockingQueue} is thread-safe on its own, but aging must remove and
 * re-insert entries atomically relative to {@link #take()} and {@link #size()}. Using a
 * single lock with a {@link Condition} keeps aging exact and prevents workers from observing
 * a half-updated heap.</p>
 */
public final class PriorityTaskQueue {

    private final PriorityBlockingQueue<ScheduledTask> queue;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();

    // Monotonic 64-bit counter: never overflows in practice (~292 years at 1B tasks/sec).
    private final AtomicLong sequence = new AtomicLong();
    private final AtomicLong promotedCount = new AtomicLong();
    private final long agingIntervalNanos; // 0 disables aging

    /** Creates a priority queue without starvation-prevention aging. */
    public PriorityTaskQueue() {
        this(Duration.ZERO);
    }

    /**
     * Creates a priority queue with optional priority aging.
     *
     * @param agingInterval wait duration per promotion step; {@code null} or {@link Duration#ZERO} disables aging
     * @throws IllegalArgumentException if {@code agingInterval} is negative
     */
    public PriorityTaskQueue(Duration agingInterval) {
        if (agingInterval != null && agingInterval.isNegative()) {
            throw new IllegalArgumentException("agingInterval must not be negative, was " + agingInterval);
        }
        this.agingIntervalNanos = agingInterval == null ? 0L : agingInterval.toNanos();
        this.queue = new PriorityBlockingQueue<>(11, ScheduledTask.PRIORITY_FIFO_COMPARATOR);
    }

    /** Enqueues a task with the given priority. Never blocks. */
    public void enqueue(Task task, TaskPriority priority) {
        Objects.requireNonNull(task, "task must not be null");
        Objects.requireNonNull(priority, "priority must not be null");
        lock.lock();
        try {
            long seq = sequence.getAndIncrement();
            ScheduledTask entry = ScheduledTask.of(seq + 1, task, priority, seq, System.nanoTime(), Instant.now());
            queue.add(entry);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    /** Enqueues a task with an explicit unique task ID and records its submission timestamp. */
    public ScheduledTask enqueue(long taskId, Task task, TaskPriority priority) {
        Objects.requireNonNull(task, "task must not be null");
        Objects.requireNonNull(priority, "priority must not be null");
        lock.lock();
        try {
            ScheduledTask entry = ScheduledTask.of(
                    taskId, task, priority, sequence.getAndIncrement(), System.nanoTime(), Instant.now());
            queue.add(entry);
            notEmpty.signal();
            return entry;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically removes and returns all queued non-poison-pill tasks.
     * Used by immediate shutdown ({@code shutdownNow()}) so unstarted tasks can be
     * accounted for as cancelled and returned to the caller.
     */
    public List<ScheduledTask> drainPendingTasks() {
        lock.lock();
        try {
            List<ScheduledTask> drained = new ArrayList<>();
            for (ScheduledTask item : queue) {
                if (!item.isPoisonPill()) {
                    drained.add(item);
                }
            }
            for (ScheduledTask item : drained) {
                queue.remove(item);
            }
            return drained;
        } finally {
            lock.unlock();
        }
    }

    /** Enqueues a shutdown poison pill that sorts strictly behind all real tasks. */
    public void enqueuePoisonPill(Task poisonPillTask) {
        Objects.requireNonNull(poisonPillTask, "poisonPillTask must not be null");
        lock.lock();
        try {
            ScheduledTask pill = ScheduledTask.poisonPill(poisonPillTask, sequence.getAndIncrement(), System.nanoTime());
            queue.add(pill);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Removes and returns the highest-priority task (FIFO on ties), blocking until
     * one is available. If aging is enabled, starved tasks are promoted first.
     */
    public ScheduledTask take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (queue.isEmpty()) {
                notEmpty.await();
            }
            if (agingIntervalNanos > 0) {
                promoteStarvedTasks(System.nanoTime());
            }
            return queue.poll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Re-evaluates waiting non-HIGH tasks and promotes any whose wait time has crossed
     * one or more aging intervals. Must be called while holding {@link #lock}.
     */
    private void promoteStarvedTasks(long nowNanos) {
        List<ScheduledTask> toPromote = null;
        for (ScheduledTask item : queue) {
            if (item.isPoisonPill() || item.getEffectivePriority() == TaskPriority.HIGH) {
                continue;
            }
            long waitNanos = nowNanos - item.getEnqueueTimeNanos();
            if (waitNanos < agingIntervalNanos) {
                continue;
            }
            long steps = waitNanos / agingIntervalNanos;
            TaskPriority target = item.getBasePriority().promoteBy(steps);
            if (target.getLevel() > item.getEffectivePriority().getLevel()) {
                if (toPromote == null) {
                    toPromote = new ArrayList<>();
                }
                toPromote.add(item);
            }
        }
        if (toPromote == null) {
            return;
        }
        for (ScheduledTask old : toPromote) {
            // ScheduledTask uses reference identity for equals(), so remove(old) targets this exact entry.
            if (queue.remove(old)) {
                long waitNanos = nowNanos - old.getEnqueueTimeNanos();
                long steps = waitNanos / agingIntervalNanos;
                TaskPriority promoted = old.getBasePriority().promoteBy(steps);
                queue.add(old.withEffectivePriority(promoted));
                promotedCount.incrementAndGet();
            }
        }
    }

    /** Approximate number of entries currently waiting in the queue. */
    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    /** Total number of priority-aging promotions performed so far. */
    public long getPromotedCount() {
        return promotedCount.get();
    }

    public boolean isAgingEnabled() {
        return agingIntervalNanos > 0;
    }
}
