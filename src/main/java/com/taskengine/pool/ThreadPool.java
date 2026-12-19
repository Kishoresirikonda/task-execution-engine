package com.taskengine.pool;

import com.taskengine.task.Task;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A fixed-size thread pool built from Thread, Runnable and a BlockingQueue.
 *
 * Producers call submit(); a fixed set of worker threads repeatedly take()
 * tasks from the shared queue and execute them.
 */
public final class ThreadPool {

    /** Marker task. A worker that takes it exits its loop. Compared by identity. */
    private static final Task POISON_PILL = new Task() {
        @Override
        public String getName() {
            return "POISON_PILL";
        }

        @Override
        public void execute() {
            // never executed: workers check for the pill before running a task
        }
    };

    private final BlockingQueue<Task> queue = new LinkedBlockingQueue<>(); // unbounded
    private final List<Thread> threads;

    // Guards the "accepting tasks?" decision so a task can never end up
    // behind the poison pills (see submit() and shutdown()).
    private final Object lifecycleLock = new Object();
    private boolean shutdown; // guarded by lifecycleLock

    private final AtomicLong completedCount = new AtomicLong();
    private final AtomicLong failedCount = new AtomicLong();

    /**
     * Creates the pool and immediately starts poolSize worker threads.
     */
    public ThreadPool(int poolSize) {
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be > 0, was " + poolSize);
        }
        List<Thread> created = new ArrayList<>(poolSize);
        for (int i = 1; i <= poolSize; i++) {
            created.add(new Thread(new Worker(), "pool-worker-" + i));
        }
        this.threads = List.copyOf(created); // immutable
        for (Thread t : threads) {
            t.start();
        }
    }

    /**
     * Adds a task to the queue. Returns immediately; a worker will run it later.
     *
     * @throws IllegalStateException if the pool has been shut down
     */
    public void submit(Task task) {
        Objects.requireNonNull(task, "task must not be null");
        synchronized (lifecycleLock) {
            if (shutdown) {
                throw new IllegalStateException(
                        "ThreadPool is shut down, cannot accept '" + task.getName() + "'");
            }
            queue.add(task); // unbounded queue: never blocks, safe to hold the lock
        }
    }

    /**
     * Graceful shutdown: no new tasks are accepted, tasks already queued still run,
     * then each worker exits. Returns immediately; use awaitTermination() to wait.
     */
    public void shutdown() {
        synchronized (lifecycleLock) {
            if (shutdown) {
                return; // idempotent
            }
            shutdown = true;
            for (int i = 0; i < threads.size(); i++) {
                queue.add(POISON_PILL); // one pill per worker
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

    /** Tasks waiting in the queue (approximate under concurrency). */
    public int getQueueSize() {
        return queue.size();
    }

    public long getCompletedCount() {
        return completedCount.get();
    }

    public long getFailedCount() {
        return failedCount.get();
    }

    /** Snapshot of every worker's Thread.State, handy for observing the lifecycle. */
    public List<Thread.State> getWorkerStates() {
        return threads.stream().map(Thread::getState).toList();
    }

    private static void log(String who, String message) {
        System.out.printf("[%s] %s%n", who, message);
    }

    /**
     * The consumer. Each pool thread runs one Worker, which loops until it
     * receives the poison pill.
     */
    private final class Worker implements Runnable {

        @Override
        public void run() {
            String name = Thread.currentThread().getName();
            log(name, "started, waiting for tasks");
            try {
                while (true) {
                    Task task = queue.take(); // blocks (WAITING) while the queue is empty
                    if (task == POISON_PILL) {
                        log(name, "shutdown signal received, exiting");
                        return;
                    }
                    runTask(name, task);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); // restore flag
                log(name, "interrupted while waiting, exiting");
            }
        }

        /** Runs one task; no matter what the task does, the worker survives. */
        private void runTask(String name, Task task) {
            log(name, "running '" + task.getName() + "'");
            try {
                task.execute();
                completedCount.incrementAndGet();
                log(name, "finished '" + task.getName() + "'");
            } catch (InterruptedException e) {
                failedCount.incrementAndGet();
                Thread.currentThread().interrupt(); // next take() will exit the loop
                log(name, "interrupted while running '" + task.getName() + "'");
            } catch (Exception e) {
                failedCount.incrementAndGet();
                log(name, "FAILED '" + task.getName() + "': " + e);
            }
        }
    }
}
