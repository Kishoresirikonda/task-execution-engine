package com.taskengine.task;

/**
 * A task that always fails, used to demonstrate exception handling.
 */
public class FailingTask implements Task {

    private final String name;

    public FailingTask(String name) {
        this.name = name;
    }

    @Override
    public String getName() {
        return name;
    }

    @Override
    public void execute() {
        throw new IllegalStateException("Something went wrong inside " + name);
    }
}
