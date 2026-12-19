package com.taskengine.monitor;

/**
 * Lifecycle state of a thread pool.
 */
public enum PoolState {
    /** Accepting and executing tasks normally. */
    RUNNING,
    /** Graceful shutdown initiated: no new tasks accepted, queued tasks drain. */
    SHUTTING_DOWN,
    /** Immediate shutdown initiated: pending tasks cancelled, workers interrupted. */
    STOPPING_NOW,
    /** All worker threads have exited. */
    TERMINATED
}
