package com.taskengine;

import com.taskengine.pool.PriorityThreadPool;
import com.taskengine.task.SleepTask;
import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;

/**
 * Demonstrates Stage 4 priority-based scheduling:
 * <ol>
 *   <li>Priority order (HIGH &gt; MEDIUM &gt; LOW) with FIFO tie-breaking inside each level.</li>
 *   <li>Non-preemptive limitation: an already-running LOW task finishes before a waiting HIGH task starts.</li>
 *   <li>Starvation prevention via aging: a waiting LOW task is promoted so it beats newer HIGH tasks.</li>
 * </ol>
 */
public class PrioritySchedulingDemo {

    public static void main(String[] args) throws InterruptedException {
        demonstratePriorityAndFifoOrder();
        System.out.println();
        demonstrateNonPreemptiveLimitation();
        System.out.println();
        demonstrateStarvationPreventionWithAging();
    }

    private static void demonstratePriorityAndFifoOrder() throws InterruptedException {
        System.out.println("=== Demo 1: Priority ordering (HIGH > MEDIUM > LOW) and FIFO ties ===");
        PriorityThreadPool pool = new PriorityThreadPool(1);

        CountDownLatch workerBusy = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);

        // Hold the single worker busy so all following tasks sit in the queue together.
        pool.submit(simpleTask("blocker", () -> {
            workerBusy.countDown();
            releaseWorker.await();
        }), TaskPriority.LOW);
        workerBusy.await();

        pool.submit(simpleTask("low-1", () -> { }), TaskPriority.LOW);
        pool.submit(simpleTask("med-1", () -> { }), TaskPriority.MEDIUM);
        pool.submit(simpleTask("high-1", () -> { }), TaskPriority.HIGH);
        pool.submit(simpleTask("low-2", () -> { }), TaskPriority.LOW);
        pool.submit(simpleTask("high-2", () -> { }), TaskPriority.HIGH);
        pool.submit(simpleTask("med-2", () -> { }), TaskPriority.MEDIUM);

        releaseWorker.countDown();
        pool.shutdown();
        pool.awaitTermination();

        System.out.println("Completed: " + pool.getCompletedCount()
                + ", failed: " + pool.getFailedCount()
                + ", left in queue: " + pool.getQueueSize());
    }

    private static void demonstrateNonPreemptiveLimitation() throws InterruptedException {
        System.out.println("=== Demo 2: Non-preemptive limitation (running LOW is not interrupted) ===");
        PriorityThreadPool pool = new PriorityThreadPool(1);

        CountDownLatch lowStarted = new CountDownLatch(1);
        pool.submit(new Task() {
            @Override
            public String getName() {
                return "long-low-task";
            }

            @Override
            public void execute() throws InterruptedException {
                lowStarted.countDown();
                Thread.sleep(300);
            }
        }, TaskPriority.LOW);

        lowStarted.await();
        System.out.println("Submitting urgent-high-task while long-low-task is ALREADY running...");
        pool.submit(new SleepTask("urgent-high-task", 50), TaskPriority.HIGH);
        pool.submit(new SleepTask("queued-low-task", 50), TaskPriority.LOW);

        pool.shutdown();
        pool.awaitTermination();
        System.out.println("Notice long-low-task finished first, then urgent-high-task preempted queued-low-task.");
    }

    private static void demonstrateStarvationPreventionWithAging() throws InterruptedException {
        System.out.println("=== Demo 3: Starvation prevention via priority aging (100ms per tier) ===");
        PriorityThreadPool pool = new PriorityThreadPool(1, true, Duration.ofMillis(100));

        CountDownLatch workerBusy = new CountDownLatch(1);
        CountDownLatch releaseWorker = new CountDownLatch(1);

        pool.submit(simpleTask("blocker", () -> {
            workerBusy.countDown();
            releaseWorker.await();
        }), TaskPriority.LOW);
        workerBusy.await();

        // Wait > 250ms while queued so old-low-task ages through MEDIUM (100ms) -> HIGH (200ms).
        pool.submit(simpleTask("old-low-task", () -> { }), TaskPriority.LOW);
        Thread.sleep(260);

        // Now a fresh HIGH task arrives. Because old-low-task has aged to HIGH and has an
        // earlier sequence number, it executes before fresh-high-task.
        pool.submit(simpleTask("fresh-high-task", () -> { }), TaskPriority.HIGH);

        releaseWorker.countDown();
        pool.shutdown();
        pool.awaitTermination();

        System.out.println("Aged promotions: " + pool.getPromotedCount());
    }

    @FunctionalInterface
    private interface Body {
        void run() throws Exception;
    }

    private static Task simpleTask(String name, Body body) {
        return new Task() {
            @Override
            public String getName() {
                return name;
            }

            @Override
            public void execute() throws Exception {
                body.run();
            }
        };
    }
}
