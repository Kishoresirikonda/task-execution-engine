package com.taskengine;

import com.taskengine.pool.ThreadPool;
import com.taskengine.task.ComputeTask;
import com.taskengine.task.FailingTask;
import com.taskengine.task.SleepTask;

public class PoolDemo {

    public static void main(String[] args) throws InterruptedException {
        ThreadPool pool = new ThreadPool(3);

        System.out.println("=== Batch 1: 7 tasks submitted to a pool of 3 workers ===");
        for (int i = 1; i <= 6; i++) {
            pool.submit(new SleepTask("io-task-" + i, 500));
        }
        pool.submit(new FailingTask("bad-task"));

        Thread.sleep(2000); // all work is done; workers now sit idle on an empty queue
        System.out.println("\nWorker states while idle: " + pool.getWorkerStates());

        System.out.println("\n=== Batch 2: submitted later, to an idle pool ===");
        pool.submit(new ComputeTask("sum-task", 1_000_000));
        pool.submit(new SleepTask("late-io-task", 300));

        pool.shutdown();            // already-queued tasks still run
        pool.awaitTermination();    // wait for the workers to exit

        System.out.println("\nCompleted: " + pool.getCompletedCount()
                + ", failed: " + pool.getFailedCount()
                + ", left in queue: " + pool.getQueueSize());
        System.out.println("Final states: " + pool.getWorkerStates());
    }
}
