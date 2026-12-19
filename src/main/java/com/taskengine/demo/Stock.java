package com.taskengine.demo;

/** Limited inventory: tryTake() must succeed exactly once per unit, never more. */
public interface Stock {
    /** Takes one unit if any is left. Returns false when sold out. */
    boolean tryTake();

    int remaining();

    String name();
}
