package com.taskengine.pool;

import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A fixed-size thread pool with priority-based scheduling ({@link TaskPriority#HIGH},
 * {@link TaskPriority#MEDIUM}, {@link TaskPriority#LOW}), FIFO tie-breaking within each
 * priority level, and optional priority aging to prevent starvation.
 *
 * <p>This class is intentionally separate from {@link ThreadPool} so Stage 1–3 behavior
 * remains completely unchanged.</p>
 *
 * <p><b>Limitation for already-running tasks:</b>
 * Priority scheduling only governs which <em>queued</em> task is selected next when a
 * worker becomes free. It is <em>non-preemptive</em>: a {@code HIGH} task submitted while
 * all workers are busy running {@code LOW} tasks must wait until at least one worker
 * finishes its current task. It does not forcibly interrupt or pause running work.</p>
 *
 * <p><b>Lock ordering:</b>
 * {@code lifecycleLock} may be held while calling {@link PriorityTaskQueue#enqueue} /
 * {@link PriorityTaskQueue#enqueuePoisonPill}, which acquires the queue's internal lock.
 * The queue never references {@code lifecycleLock}, so lock inversion cannot occur.</p>
 */
public final class PriorityThreadPool {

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
    private final List<Thread> threads;
    private final boolean verbose;

    // Guards check-then-act between shutdown state and enqueueing (same invariant as ThreadPool).
    private final Object lifecycleLock = new Object();
    private boolean shutdown; // guarded by lifecycleLock

    private final AtomicLong submittedCount = new AtomicLong();
    private final AtomicInteger activeCount = new AtomicInteger();
    private final AtomicLong completedCount = new AtomicLong();
    private final AtomicLong failedCount = new AtomicLong();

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
     * @param verbose       {@code false} silences worker logging (useful for stress tests)
     * @param agingInterval wait duration per priority promotion step ({@code null} or
     *                      {@link Duration#ZERO} disables aging)
     */
    public PriorityThreadPool(int poolSize, boolean verbose, Duration agingInterval) {
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be > 0, was " + poolSize);
        }
        this.queue = new PriorityTaskQueue(agingInterval);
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
        submit(task, TaskPriority.MEDIUM);
    }

    /**
     * Submits a task with the specified {@link TaskPriority}.
     *
     * @throws IllegalStateException if the pool has been shut down
     */
    public void submit(Task task, TaskPriority priority) {
        Objects.requireNonNull(task, "task must not be null");
        Objects.requireNonNull(priority, "priority must not be null");
        synchronized (lifecycleLock) {
            if (shutdown) {
                throw new IllegalStateException(
                        "PriorityThreadPool is shut down, cannot accept '" + task.getName() + "'");
            }
            // Increment before enqueueing so completed+failed never exceeds submitted.
            submittedCount.incrementAndGet();
            queue.enqueue(task, priority);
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
            for (int i = 0; i < threads.size(); i++) {
                queue.enqueuePoisonPill(POISON_PILL);
            }
        }
    }

    /** Blocks until every worker thread has terminated. */
    public void awaitTermination() throws InterruptedException {
        for (Thread t : threads) {
            t.join();
        }
    }

    public int getPoolSize() {
        return threads.size();
    }

    public int getQueueSize() {
        return queue.size();
    }

    public long getSubmittedCount() {
        return submittedCount.get();
    }

    public int getActiveCount() {
        return activeCount.get();
    }

    public long getCompletedCount() {
        return completedCount.get();
    }

    public long getFailedCount() {
        return failedCount.get();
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
                    runTask(name, entry);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log(name, "interrupted while waiting, exiting");
            }
        }

        private void runTask(String name, ScheduledTask entry) {
            Task task = entry.getTask();
            String priorityLabel = entry.getEffectivePriority() == entry.getBasePriority()
                    ? entry.getEffectivePriority().name()
                    : entry.getBasePriority().name() + "->" + entry.getEffectivePriority().name();
            activeCount.incrementAndGet();
            log(name, "running '" + task.getName() + "' [priority=" + priorityLabel + "]");
            try {
                task.execute();
                completedCount.incrementAndGet();
                log(name, "finished '" + task.getName() + "'");
            } catch (InterruptedException e) {
                failedCount.incrementAndGet();
                Thread.currentThread().interrupt();
                log(name, "interrupted while running '" + task.getName() + "'");
            } catch (Throwable t) {
                failedCount.incrementAndGet();
                log(name, "FAILED '" + task.getName() + "': " + t);
            } finally {
                activeCount.decrementAndGet();
            }
        }
    }
}
