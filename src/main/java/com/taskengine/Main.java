package com.taskengine;

import com.taskengine.task.ComputeTask;
import com.taskengine.task.FailingTask;
import com.taskengine.task.SleepTask;
import com.taskengine.worker.WorkerThread;

import java.util.List;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        List<WorkerThread> workers = List.of(
                new WorkerThread("worker-1", new ComputeTask("sum-task", 1_000_000)),
                new WorkerThread("worker-2", new SleepTask("io-task", 1500)),
                new WorkerThread("worker-3", new FailingTask("bad-task"))
        );

        printStates("Before start()", workers);      // NEW

        for (WorkerThread w : workers) {
            w.start();                                // NOT run()!
        }

        Thread.sleep(300);                            // let them make progress
        printStates("300 ms after start()", workers);

        for (WorkerThread w : workers) {
            w.join();                                 // wait for termination
        }

        printStates("After join()", workers);         // TERMINATED

        System.out.println("\nSummary:");
        for (WorkerThread w : workers) {
            System.out.printf("  %s -> %s%n", w.getName(),
                    w.hasFailed() ? "FAILED (" + w.getFailure().getMessage() + ")" : "OK");
        }
    }

    private static void printStates(String label, List<WorkerThread> workers) {
        System.out.println("\n--- " + label + " ---");
        for (WorkerThread w : workers) {
            System.out.printf("  %s : %s%n", w.getName(), w.getState());
        }
    }
}
