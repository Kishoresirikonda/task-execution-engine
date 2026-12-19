package com.taskengine.demo;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Five implementations of the same counter. Only the last three are correct.
 * The interesting question for each: what exactly does it protect against?
 */
public final class Counters {

    private Counters() {
    }

    /**
     * BROKEN. count++ is three steps: read, add 1, write. Two threads can both read 41
     * and both write 42: one increment is lost (a "lost update").
     */
    public static final class UnsafeCounter implements Counter {
        private long count;

        @Override
        public void increment() {
            count++;
        }

        @Override
        public long get() {
            return count;
        }

        @Override
        public String name() {
            return "plain long";
        }
    }

    /**
     * STILL BROKEN. volatile fixes VISIBILITY (writes are seen by other threads) but not
     * ATOMICITY: count++ is still read-then-write, so updates are still lost.
     */
    public static final class VolatileCounter implements Counter {
        private volatile long count;

        @Override
        public void increment() {
            count++;
        }

        @Override
        public long get() {
            return count;
        }

        @Override
        public String name() {
            return "volatile long";
        }
    }

    /**
     * CORRECT. The intrinsic lock makes read-add-write one indivisible step AND gives
     * visibility. get() is synchronized too, otherwise a reader might see a stale value.
     */
    public static final class SynchronizedCounter implements Counter {
        private long count; // guarded by "this"

        @Override
        public synchronized void increment() {
            count++;
        }

        @Override
        public synchronized long get() {
            return count;
        }

        @Override
        public String name() {
            return "synchronized";
        }
    }

    /**
     * CORRECT. Same guarantee as synchronized, but explicit. The unlock MUST be in a
     * finally block, otherwise an exception between lock() and unlock() leaves the lock
     * held forever. Only worth it over synchronized when you need tryLock, timeouts,
     * interruptible locking, fairness or several Conditions (none of which a counter needs).
     */
    public static final class LockedCounter implements Counter {
        private final ReentrantLock lock = new ReentrantLock();
        private long count; // guarded by lock

        @Override
        public void increment() {
            lock.lock();
            try {
                count++;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public long get() {
            lock.lock();
            try {
                return count;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public String name() {
            return "ReentrantLock";
        }
    }

    /**
     * CORRECT and the best fit for a lone counter: one hardware atomic instruction
     * (or CAS retry loop), no lock, no blocking, no deadlock possible.
     */
    public static final class AtomicCounter implements Counter {
        private final AtomicLong count = new AtomicLong();

        @Override
        public void increment() {
            count.incrementAndGet();
        }

        @Override
        public long get() {
            return count.get();
        }

        @Override
        public String name() {
            return "AtomicLong";
        }
    }
}
