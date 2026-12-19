package com.taskengine.task;

/**
 * Scheduling priority for tasks submitted to {@link com.taskengine.pool.PriorityThreadPool}.
 *
 * Higher {@link #getLevel() level} values are scheduled ahead of lower values.
 */
public enum TaskPriority {

    LOW(1),
    MEDIUM(2),
    HIGH(3);

    private final int level;

    TaskPriority(int level) {
        this.level = level;
    }

    /** Numeric priority level (higher means more urgent). */
    public int getLevel() {
        return level;
    }

    /**
     * Returns the priority obtained by promoting this priority by {@code steps} tiers,
     * capped at {@link #HIGH}. Uses {@code long} arithmetic so large step counts can
     * never overflow and wrap around to a lower priority.
     */
    public TaskPriority promoteBy(long steps) {
        if (steps <= 0 || this == HIGH) {
            return this;
        }
        // Check directly against the finite enum levels rather than casting steps to int.
        if (this == LOW) {
            return steps == 1 ? MEDIUM : HIGH;
        }
        // this == MEDIUM and steps >= 1
        return HIGH;
    }
}
