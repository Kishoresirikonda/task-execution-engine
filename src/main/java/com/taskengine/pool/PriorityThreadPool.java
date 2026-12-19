package com.taskengine.pool;

import com.taskengine.monitor.ConsoleDashboard;
import com.taskengine.monitor.PoolMetrics;
import com.taskengine.monitor.PoolMonitor;
import com.taskengine.monitor.PoolState;
import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A fixed-size thread pool with priority-based scheduling ({@link TaskPriority#HIGH},
 * {@link TaskPriority#MEDIUM}, {@link TaskPriority#LOW}), FIFO tie-breaking within each
 * priority level, optional priority aging to prevent starvation, atomic monitoring
 * metrics, task IDs/timestamps, and graceful plus immediate shutdown policies.
 *
 * <p>This class is intentionally separate from {@link ThreadPool} so Stage 1–3 behavior
 * remains completely unchanged.</p>
 *
 * <p><b>Graceful vs immediate shutdown:</b>
 * <ul>
 *   <li>{@link #shutdown()} stops accepting new tasks and lets every already-accepted
 *       task (including {@code LOW} priority) finish before workers exit on poison pills.</li>
 *   <li>{@link #shutdownNow()} stops accepting new tasks, drains and cancels all queued
 *       tasks (returning them to the caller), and interrupts every worker thread. Because
 *       Java interruption is cooperative, already-running tasks that ignore
 *       {@link InterruptedException} or never check {@link Thread#isInterrupted()} will
 *       continue until they finish naturally.</li>
 * </ul>
 *
 * <p><b>Lock ordering (strictly acyclic, deadlock-free):</b>
 * {@code lifecycleLock} -&gt; {@code PriorityTaskQueue.lock}, and
 * {@code lifecycleLock} -&gt; {@code PoolMonitor} lock. Neither the queue nor the monitor
 * calls back into {@code PriorityThreadPool}.</p>
 */
public final class PriorityThreadPool {

    private static final int DEFAULT_RECENT_HISTORY = 50;

    /** Marker task used to shut workers down cleanly after all queued tasks run. */
    private static final Task POISON_PILL = new Task() {
        @Override
        public String getName() {
            return "POISON_PILL";
        }

        @Override
        public void execute() {
            // never executed: workers check entry.isPoisonPill() first
        }
    };

    private final PriorityTaskQueue queue;
    private final PoolMonitor monitor;
    private final List<Thread> threads;
    private final boolean verbose;

    // Monotonic 1-based task ID assigned to each accepted task.
    private final AtomicLong nextTaskId = new AtomicLong(1);

    // Guards check-then-act between lifecycle flags, queue operations, and monitor transitions.
    private final Object lifecycleLock = new Object();
    private boolean shutdown;          // guarded by lifecycleLock
    private boolean immediateShutdown; // guarded by lifecycleLock
    private boolean poisonPillsSent;   // guarded by lifecycleLock

    /** Creates a verbose priority thread pool with starvation-prevention aging disabled. */
    public PriorityThreadPool(int poolSize) {
        this(poolSize, true, Duration.ZERO);
    }

    /** Creates a priority thread pool with optional logging and aging disabled. */
    public PriorityThreadPool(int poolSize, boolean verbose) {
        this(poolSize, verbose, Duration.ZERO);
    }

    /**
     * Creates a priority thread pool and starts {@code poolSize} worker threads immediately.
     *
     * @param poolSize      number of worker threads (must be {@code > 0})
     * @param verbose       {@code false} silences worker logging (useful for stress/benchmark tests)
     * @param agingInterval wait duration per priority promotion step ({@code null} or
     *                      {@link Duration#ZERO} disables aging)
     */
    public PriorityThreadPool(int poolSize, boolean verbose, Duration agingInterval) {
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be > 0, was " + poolSize);
        }
        this.queue = new PriorityTaskQueue(agingInterval);
        this.monitor = new PoolMonitor(poolSize, DEFAULT_RECENT_HISTORY, queue::getPromotedCount);
        this.verbose = verbose;
        List<Thread> created = new ArrayList<>(poolSize);
        for (int i = 1; i <= poolSize; i++) {
            created.add(new Thread(new Worker(), "priority-worker-" + i));
        }
        this.threads = List.copyOf(created);
        for (Thread t : threads) {
            t.start();
        }
    }

    /** Submits a task with default priority ({@link TaskPriority#MEDIUM}). */
    public void submit(Task task) {
        submitWithId(task, TaskPriority.MEDIUM);
    }

    /**
     * Submits a task with the specified {@link TaskPriority}.
     *
     * @throws IllegalStateException if shutdown has already begun
     */
    public void submit(Task task, TaskPriority priority) {
        submitWithId(task, priority);
    }

    /** Submits a task with default priority and returns its assigned unique ID. */
    public long submitWithId(Task task) {
        return submitWithId(task, TaskPriority.MEDIUM);
    }

    /**
     * Submits a task with the specified priority and returns its assigned unique ID.
     *
     * @throws IllegalStateException if shutdown has already begun
     */
    public long submitWithId(Task task, TaskPriority priority) {
        Objects.requireNonNull(task, "task must not be null");
        Objects.requireNonNull(priority, "priority must not be null");
        synchronized (lifecycleLock) {
            if (shutdown) {
                monitor.onRejected();
                throw new IllegalStateException(
                        "PriorityThreadPool is shut down, cannot accept '" + task.getName() + "'");
            }
            long taskId = nextTaskId.getAndIncrement();
            // Transition pending/submitted BEFORE enqueueing so completed+failed never exceeds submitted.
            monitor.onSubmitted();
            queue.enqueue(taskId, task, priority);
            return taskId;
        }
    }

    /**
     * Graceful shutdown: rejects new tasks, lets all queued tasks (including LOW priority)
     * execute before workers observe poison pills and exit.
     */
    public void shutdown() {
        synchronized (lifecycleLock) {
            if (shutdown) {
                return; // idempotent
            }
            shutdown = true;
            sendPoisonPillsLocked();
        }
    }

    /**
     * Immediate shutdown: rejects new tasks, drains and cancels all queued tasks that have
     * not started yet, and interrupts every worker thread.
     *
     * <p><b>Limitation:</b> interruption in Java is cooperative. A running task that ignores
     * {@link InterruptedException} or performs uninterruptible CPU work will continue until it
     * exits or checks {@link Thread#isInterrupted()}.</p>
     *
     * @return tasks removed from the queue before execution began
     */
    public List<Task> shutdownNow() {
        List<ScheduledTask> drained;
        synchronized (lifecycleLock) {
            shutdown = true;
            immediateShutdown = true;
            drained = queue.drainPendingTasks();
            for (ScheduledTask entry : drained) {
                monitor.onCancelled(
                        entry.getTaskId(),
                        entry.getTask().getName(),
                        entry.getBasePriority(),
                        entry.getEffectivePriority(),
                        entry.getSubmittedAt());
            }
            sendPoisonPillsLocked();
            for (Thread t : threads) {
                t.interrupt();
            }
        }
        return drained.stream().map(ScheduledTask::getTask).toList();
    }

    private void sendPoisonPillsLocked() {
        if (poisonPillsSent) {
            return;
        }
        poisonPillsSent = true;
        for (int i = 0; i < threads.size(); i++) {
            queue.enqueuePoisonPill(POISON_PILL);
        }
    }

    /** Blocks until every worker thread has terminated. */
    public void awaitTermination() throws InterruptedException {
        for (Thread t : threads) {
            t.join();
        }
    }

    /**
     * Blocks until every worker thread has terminated or the timeout elapses.
     *
     * @return {@code true} if all workers terminated before the timeout, {@code false} otherwise
     */
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        Objects.requireNonNull(unit, "unit must not be null");
        long deadlineNanos = System.nanoTime() + unit.toNanos(timeout);
        for (Thread t : threads) {
            while (t.isAlive()) {
                long remainingNanos = deadlineNanos - System.nanoTime();
                if (remainingNanos <= 0) {
                    return false;
                }
                long millis = remainingNanos / 1_000_000L;
                int nanos = (int) (remainingNanos % 1_000_000L);
                t.join(millis, nanos);
            }
        }
        return true;
    }

    public PoolState getPoolState() {
        boolean allTerminated = threads.stream().allMatch(t -> t.getState() == Thread.State.TERMINATED);
        synchronized (lifecycleLock) {
            if (allTerminated) {
                return PoolState.TERMINATED;
            }
            if (immediateShutdown) {
                return PoolState.STOPPING_NOW;
            }
            if (shutdown) {
                return PoolState.SHUTTING_DOWN;
            }
            return PoolState.RUNNING;
        }
    }

    /** Captures a single atomic, internally consistent snapshot of all pool counters and recent tasks. */
    public PoolMetrics getMetrics() {
        return monitor.snapshot(getPoolState());
    }

    /** Prints the console monitoring dashboard without task execution history. */
    public void printDashboard() {
        printDashboard(false);
    }

    /** Prints the console monitoring dashboard, optionally including recent task execution records. */
    public void printDashboard(boolean includeHistory) {
        ConsoleDashboard.print(getMetrics(), includeHistory);
    }

    public int getPoolSize() {
        return threads.size();
    }

    public int getQueueSize() {
        return queue.size();
    }

    public long getSubmittedCount() {
        return getMetrics().submitted();
    }

    public int getActiveCount() {
        return (int) getMetrics().running();
    }

    public long getCompletedCount() {
        return getMetrics().completed();
    }

    public long getFailedCount() {
        return getMetrics().failed();
    }

    public long getCancelledCount() {
        return getMetrics().cancelled();
    }

    public long getRejectedCount() {
        return getMetrics().rejected();
    }

    public long getPromotedCount() {
        return queue.getPromotedCount();
    }

    public List<Thread.State> getWorkerStates() {
        return threads.stream().map(Thread::getState).toList();
    }

    private void log(String who, String message) {
        if (verbose) {
            System.out.printf("[%s] %s%n", who, message);
        }
    }

    private final class Worker implements Runnable {

        @Override
        public void run() {
            String name = Thread.currentThread().getName();
            log(name, "started, waiting for tasks");
            try {
                while (true) {
                    ScheduledTask entry = queue.take();
                    if (entry.isPoisonPill()) {
                        log(name, "shutdown signal received, exiting");
                        return;
                    }
                    // Transition pending -> running (or pending -> cancelled if shutdownNow raced with take()).
                    synchronized (lifecycleLock) {
                        if (immediateShutdown) {
                            monitor.onCancelled(
                                    entry.getTaskId(),
                                    entry.getTask().getName(),
                                    entry.getBasePriority(),
                                    entry.getEffectivePriority(),
                                    entry.getSubmittedAt());
                            log(name, "cancelled #" + entry.getTaskId() + " '" + entry.getTask().getName()
                                    + "' due to immediate shutdown, exiting");
                            return;
                        }
                        monitor.onStarted();
                    }
                    runTask(name, entry);
                    if (Thread.currentThread().isInterrupted()) {
                        log(name, "interrupt flag set, exiting worker loop");
                        return;
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log(name, "interrupted while waiting, exiting");
            }
        }

        private void runTask(String name, ScheduledTask entry) {
            Task task = entry.getTask();
            long taskId = entry.getTaskId();
            String priorityLabel = entry.getEffectivePriority() == entry.getBasePriority()
                    ? entry.getEffectivePriority().name()
                    : entry.getBasePriority().name() + "->" + entry.getEffectivePriority().name();

            Instant startedAt = Instant.now();
            long startNanos = System.nanoTime();
            log(name, "running #" + taskId + " '" + task.getName() + "' [priority=" + priorityLabel + "]");
            try {
                task.execute();
                long durationNanos = System.nanoTime() - startNanos;
                Instant finishedAt = Instant.now();
                monitor.onCompleted(
                        taskId, task.getName(), entry.getBasePriority(), entry.getEffectivePriority(),
                        name, entry.getSubmittedAt(), startedAt, finishedAt, durationNanos);
                log(name, "finished #" + taskId + " '" + task.getName() + "'");
            } catch (InterruptedException e) {
                long durationNanos = System.nanoTime() - startNanos;
                Instant finishedAt = Instant.now();
                Thread.currentThread().interrupt();
                monitor.onFailed(
                        taskId, task.getName(), entry.getBasePriority(), entry.getEffectivePriority(),
                        name, entry.getSubmittedAt(), startedAt, finishedAt, durationNanos, e);
                log(name, "interrupted while running #" + taskId + " '" + task.getName() + "'");
            } catch (Throwable t) {
                long durationNanos = System.nanoTime() - startNanos;
                Instant finishedAt = Instant.now();
                monitor.onFailed(
                        taskId, task.getName(), entry.getBasePriority(), entry.getEffectivePriority(),
                        name, entry.getSubmittedAt(), startedAt, finishedAt, durationNanos, t);
                log(name, "FAILED #" + taskId + " '" + task.getName() + "': " + t);
            }
        }
    }
}
