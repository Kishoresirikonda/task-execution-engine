package com.taskengine;

import com.taskengine.pool.PriorityThreadPool;
import com.taskengine.task.ComputeTask;
import com.taskengine.task.FailingTask;
import com.taskengine.task.SleepTask;
import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Demonstrates Stage 5 monitoring dashboard, unique task IDs, execution timestamps,
 * error isolation, graceful shutdown, and immediate shutdown ({@code shutdownNow()}).
 */
public class MonitoringDashboardDemo {

    public static void main(String[] args) throws InterruptedException {
        demonstrateGracefulShutdownDashboard();
        System.out.println();
        demonstrateImmediateShutdownDashboard();
    }

    private static void demonstrateGracefulShutdownDashboard() throws InterruptedException {
        System.out.println("=== Demo 1: Graceful shutdown with mixed priorities, failure, and dashboard ===");
        PriorityThreadPool pool = new PriorityThreadPool(2, false, Duration.ofMillis(120));

        pool.submit(new SleepTask("db-query", 80), TaskPriority.LOW);
        pool.submit(new SleepTask("email-batch", 60), TaskPriority.LOW);
        pool.submit(new FailingTask("bad-payload"), TaskPriority.HIGH);
        pool.submit(new ComputeTask("risk-score", 200_000), TaskPriority.HIGH);
        pool.submit(new SleepTask("cache-refresh", 40), TaskPriority.MEDIUM);

        System.out.println("--- Live snapshot mid-execution ---");
        pool.printDashboard(false);

        pool.shutdown();
        try {
            pool.submit(new SleepTask("late-arrival", 10), TaskPriority.HIGH);
        } catch (IllegalStateException e) {
            System.out.println("Rejected after shutdown: " + e.getMessage());
        }

        pool.awaitTermination();
        System.out.println("--- Final dashboard after graceful shutdown ---");
        pool.printDashboard(true);
    }

    private static void demonstrateImmediateShutdownDashboard() throws InterruptedException {
        System.out.println("=== Demo 2: Immediate shutdownNow() while tasks are running and pending ===");
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        CountDownLatch running = new CountDownLatch(1);

        pool.submit(new Task() {
            @Override
            public String getName() {
                return "long-running-job";
            }

            @Override
            public void execute() throws InterruptedException {
                running.countDown();
                Thread.sleep(5_000);
            }
        }, TaskPriority.HIGH);

        running.await();
        pool.submit(new SleepTask("queued-med-1", 100), TaskPriority.MEDIUM);
        pool.submit(new SleepTask("queued-low-1", 100), TaskPriority.LOW);
        pool.submit(new SleepTask("queued-low-2", 100), TaskPriority.LOW);

        List<Task> unstarted = pool.shutdownNow();
        pool.awaitTermination();

        System.out.println("Unstarted tasks returned by shutdownNow(): "
                + unstarted.stream().map(Task::getName).toList());
        pool.printDashboard(true);
    }
}
