package com.taskengine.worker;

import com.taskengine.task.Task;

import java.util.Objects;

/**
 * A thread that executes exactly one Task and then terminates.
 * (In a later stage, a worker will loop and pull many tasks from a queue.)
 */
public class WorkerThread extends Thread {

    private final Task task;
    private volatile Exception failure; // written by this thread, read by main

    public WorkerThread(String workerName, Task task) {
        super(workerName); // gives the thread a readable name
        this.task = Objects.requireNonNull(task, "task must not be null");
    }

    @Override
    public void run() {
        log("started task '" + task.getName() + "'");
        long startNanos = System.nanoTime();
        try {
            task.execute();
            long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;
            log("completed '" + task.getName() + "' in " + elapsedMs + " ms");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // restore the interrupt flag
            failure = e;
            log("interrupted while running '" + task.getName() + "'");
        } catch (Exception e) {
            failure = e;
            log("FAILED '" + task.getName() + "': " + e);
        } finally {
            log("exiting");
        }
    }

    /** True if the task threw an exception. */
    public boolean hasFailed() {
        return failure != null;
    }

    public Exception getFailure() {
        return failure;
    }

    private void log(String message) {
        System.out.printf("[%s] %s%n", getName(), message);
    }
}
