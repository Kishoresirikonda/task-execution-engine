package com.taskengine.demo;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Check-then-act races: "if (units > 0) units--" reads a value, decides, then acts on a
 * value that may be stale by then. Each step is fine alone; the COMBINATION must be atomic.
 */
public final class Stocks {

    private Stocks() {
    }

    /**
     * BROKEN. Two threads can both see units == 1, both pass the check, both decrement:
     * we sell two items but had one, and units ends at -1.
     * Thread.yield() deliberately widens the window so the demo reproduces reliably.
     * Real races have tiny windows, which is exactly why they hide for months.
     */
    public static final class UnsafeStock implements Stock {
        private int units;

        public UnsafeStock(int units) {
            this.units = units;
        }

        @Override
        public boolean tryTake() {
            if (units > 0) {      // check
                Thread.yield();   // (widen the race window for the demo)
                units--;          // act
                return true;
            }
            return false;
        }

        @Override
        public int remaining() {
            return units;
        }

        @Override
        public String name() {
            return "check-then-act, no lock";
        }
    }

    /** CORRECT. Check and act are inside ONE synchronized block, so they are atomic together. */
    public static final class SynchronizedStock implements Stock {
        private int units; // guarded by "this"

        public SynchronizedStock(int units) {
            this.units = units;
        }

        @Override
        public synchronized boolean tryTake() {
            if (units > 0) {
                Thread.yield(); // same widened window as UnsafeStock: the lock makes it harmless
                units--;
                return true;
            }
            return false;
        }

        @Override
        public synchronized int remaining() {
            return units;
        }

        @Override
        public String name() {
            return "synchronized";
        }
    }

    /**
     * CORRECT and lock-free: compare-and-set retries until the value we checked is still the
     * value we replace. Note that "if (units.get() > 0) units.decrementAndGet()" would still
     * be BROKEN: each call is atomic, but the pair is not.
     */
    public static final class CasStock implements Stock {
        private final AtomicInteger units;

        public CasStock(int units) {
            this.units = new AtomicInteger(units);
        }

        @Override
        public boolean tryTake() {
            while (true) {
                int current = units.get();
                if (current <= 0) {
                    return false;
                }
                if (units.compareAndSet(current, current - 1)) {
                    return true;
                }
                // someone else changed it between get() and CAS: loop and re-check
            }
        }

        @Override
        public int remaining() {
            return units.get();
        }

        @Override
        public String name() {
            return "AtomicInteger CAS loop";
        }
    }
}
