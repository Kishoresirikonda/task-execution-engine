package com.taskengine.demo;

/** A shared counter that many worker threads increment at the same time. */
public interface Counter {
    void increment();

    long get();

    String name();
}
