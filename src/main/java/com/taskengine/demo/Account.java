package com.taskengine.demo;

import java.util.concurrent.locks.ReentrantLock;

/**
 * A bank account with its own lock. Moving money touches TWO accounts, so a transfer
 * needs two locks at once: the classic setup for deadlock.
 */
public final class Account {

    private final int id;
    private final ReentrantLock lock = new ReentrantLock();
    private long balance; // guarded by lock

    public Account(int id, long openingBalance) {
        this.id = id;
        this.balance = openingBalance;
    }

    public int id() {
        return id;
    }

    ReentrantLock lock() {
        return lock;
    }

    /** Caller must hold this account's lock. */
    void applyDelta(long delta) {
        balance += delta;
    }

    /** Thread-safe read. */
    public long balance() {
        lock.lock();
        try {
            return balance;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String toString() {
        return "Account#" + id;
    }
}
