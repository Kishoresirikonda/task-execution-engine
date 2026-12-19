package com.taskengine.task;

/**
 * A unit of work that can be executed by a worker thread.
 */
public interface Task {

    /** Human-readable name, used in log output. */
    String getName();

    /**
     * Performs the work. Declared with "throws Exception" so that task authors
     * can let checked exceptions (like InterruptedException or IOException)
     * propagate instead of wrapping them.
     */
    void execute() throws Exception;
}
