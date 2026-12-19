package com.taskengine.demo;

import com.taskengine.task.Task;

/**
 * Tiny helper so demos and tests can write tasks as lambdas without touching
 * the Stage 1 Task interface.
 */
public final class Tasks {

    @FunctionalInterface
    public interface Body {
        void run() throws Exception;
    }

    private Tasks() {
    }

    public static Task of(String name, Body body) {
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
