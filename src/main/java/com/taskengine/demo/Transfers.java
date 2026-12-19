package com.taskengine.demo;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Three ways to lock two accounts. Balances may go negative on purpose: the invariant
 * we care about here is that the TOTAL amount of money never changes.
 */
public final class Transfers {

    private Transfers() {
    }

    /**
     * DEADLOCK-PRONE. Always locks "from" first, then "to". Thread 1 does A->B (locks A,
     * wants B) while thread 2 does B->A (locks B, wants A): each holds what the other needs.
     * pauseMillis widens the window between the two lock() calls so the demo is deterministic.
     */
    public static void transferNaive(Account from, Account to, long amount, long pauseMillis) {
        from.lock().lock();
        try {
            sleepQuietly(pauseMillis);
            to.lock().lock(); // blocks forever if the other thread holds "to" and wants "from"
            try {
                from.applyDelta(-amount);
                to.applyDelta(amount);
            } finally {
                to.lock().unlock();
            }
        } finally {
            from.lock().unlock();
        }
    }

    /**
     * FIX 1: LOCK ORDERING. Every thread locks the account with the smaller id first, no
     * matter which direction the money flows. A circular wait needs someone to hold the
     * higher lock while waiting for the lower one, and nobody ever does.
     */
    public static void transferOrdered(Account from, Account to, long amount) {
        Account first = from.id() < to.id() ? from : to;
        Account second = (first == from) ? to : from;
        first.lock().lock();
        try {
            second.lock().lock(); // reentrant: harmless if from == to
            try {
                from.applyDelta(-amount);
                to.applyDelta(amount);
            } finally {
                second.lock().unlock();
            }
        } finally {
            first.lock().unlock();
        }
    }

    /**
     * FIX 2: NEVER WAIT WHILE HOLDING. tryLock() returns immediately instead of blocking; if
     * we cannot get both locks we release everything, back off a random moment and retry,
     * giving up after timeoutMillis. Random back-off prevents "livelock" (both threads
     * retrying in lockstep forever). Costs: extra complexity, and the caller must handle
     * a false result.
     *
     * @return true if the transfer happened, false if it timed out
     */
    public static boolean transferTryLock(Account from, Account to, long amount, long timeoutMillis)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (true) {
            if (from.lock().tryLock()) {
                try {
                    if (to.lock().tryLock()) {
                        try {
                            from.applyDelta(-amount);
                            to.applyDelta(amount);
                            return true;
                        } finally {
                            to.lock().unlock();
                        }
                    }
                } finally {
                    from.lock().unlock(); // we did not get both: let go of what we hold
                }
            }
            if (System.nanoTime() - deadline >= 0) {
                return false;
            }
            Thread.sleep(ThreadLocalRandom.current().nextInt(1, 4));
        }
    }

    private static void sleepQuietly(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
