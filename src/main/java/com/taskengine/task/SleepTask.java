package com.taskengine.task;

/**
 * Simulates an I/O-bound task (network call, disk read) by sleeping.
 */
public class SleepTask implements Task {

    private final String name;
    private final long millis;

    public SleepTask(String name, long millis) {
        this.name = name;
        this.millis = millis;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public void execute() throws InterruptedException {
        System.out.printf("[%s] %s sleeping for %d ms...%n",
                Thread.currentThread().getName(), name, millis);
        Thread.sleep(millis); // thread enters TIMED_WAITING here
    }
}
