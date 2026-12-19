package com.taskengine.task;

/**
 * A CPU-bound task: sums the numbers from 1 to n.
 */
public class ComputeTask implements Task {

    private final String name;
    private final long n;

    public ComputeTask(String name, long n) {
        this.name = name;
        this.n = n;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public void execute() {
        long sum = 0;
        for (long i = 1; i <= n; i++) {
            sum += i;
        }
        System.out.printf("[%s] %s result: sum(1..%d) = %d%n",
                Thread.currentThread().getName(), name, n, sum);
    }
}
