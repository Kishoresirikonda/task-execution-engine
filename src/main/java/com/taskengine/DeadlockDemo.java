package com.taskengine;

import com.taskengine.demo.Account;
import com.taskengine.demo.Tasks;
import com.taskengine.demo.Transfers;
import com.taskengine.pool.ThreadPool;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Stage 3 demo 2: create a REAL deadlock, detect it the way you would in production
 * (a thread dump API), then run the same kind of workload safely on the pool.
 */
public class DeadlockDemo {

    public static void main(String[] args) throws InterruptedException {
        deliberateDeadlock();
        safeWorkloads();
    }

    private static void deliberateDeadlock() throws InterruptedException {
        System.out.println("=== 1. Deliberate deadlock (two opposite transfers, naive lock order) ===");
        Account a = new Account(1, 1000);
        Account b = new Account(2, 1000);

        // Daemon threads so the stuck threads cannot keep the JVM alive at the end of main.
        Thread t1 = new Thread(() -> Transfers.transferNaive(a, b, 10, 300), "transfer-A-to-B");
        Thread t2 = new Thread(() -> Transfers.transferNaive(b, a, 10, 300), "transfer-B-to-A");
        t1.setDaemon(true);
        t2.setDaemon(true);
        t1.start();
        t2.start();

        Thread.sleep(1000); // both are long past their 300 ms pause: they should be stuck now
        System.out.println("  states: " + t1.getName() + "=" + t1.getState()
                + ", " + t2.getName() + "=" + t2.getState());

        ThreadMXBean mx = ManagementFactory.getThreadMXBean();
        long[] ids = mx.findDeadlockedThreads(); // covers monitors AND ReentrantLock
        if (ids == null) {
            System.out.println("  no deadlock detected (unexpected)");
            return;
        }
        System.out.println("  DEADLOCK detected, " + ids.length + " threads in the cycle:");
        for (ThreadInfo info : mx.getThreadInfo(ids)) {
            System.out.printf("    %-16s %-8s waiting for %s, held by %s%n",
                    info.getThreadName(), info.getThreadState(),
                    info.getLockName(), info.getLockOwnerName());
        }
        System.out.println("  (in production: jstack <pid> or jcmd <pid> Thread.print shows the same)");
    }

    private static void safeWorkloads() throws InterruptedException {
        int accountCount = 4;
        int transfers = 20_000;

        System.out.printf("%n=== 2. Same opposing transfers, fixed: %d transfers, 8 workers ===%n", transfers);

        // Fix 1: lock ordering
        Account[] accounts = newAccounts(accountCount);
        ThreadPool pool = new ThreadPool(8, false);
        long start = System.nanoTime();
        for (int i = 0; i < transfers; i++) {
            pool.submit(Tasks.of("ordered-" + i, () -> {
                Account[] pair = randomPair(accounts);
                Transfers.transferOrdered(pair[0], pair[1], 5);
            }));
        }
        pool.shutdown();
        pool.awaitTermination();
        report("lock ordering", accounts, (System.nanoTime() - start) / 1_000_000, 0);

        // Fix 2: tryLock with back-off and timeout
        Account[] accounts2 = newAccounts(accountCount);
        AtomicInteger timedOut = new AtomicInteger();
        ThreadPool pool2 = new ThreadPool(8, false);
        start = System.nanoTime();
        for (int i = 0; i < transfers; i++) {
            pool2.submit(Tasks.of("trylock-" + i, () -> {
                Account[] pair = randomPair(accounts2);
                if (!Transfers.transferTryLock(pair[0], pair[1], 5, 2000)) {
                    timedOut.incrementAndGet();
                }
            }));
        }
        pool2.shutdown();
        pool2.awaitTermination();
        report("tryLock + back-off", accounts2, (System.nanoTime() - start) / 1_000_000, timedOut.get());
    }

    private static Account[] newAccounts(int n) {
        Account[] accounts = new Account[n];
        for (int i = 0; i < n; i++) {
            accounts[i] = new Account(i + 1, 1000);
        }
        return accounts;
    }

    private static Account[] randomPair(Account[] accounts) {
        ThreadLocalRandom r = ThreadLocalRandom.current();
        int from = r.nextInt(accounts.length);
        int to = (from + 1 + r.nextInt(accounts.length - 1)) % accounts.length; // != from
        return new Account[]{accounts[from], accounts[to]};
    }

    private static void report(String label, Account[] accounts, long ms, int timedOut) {
        long total = 0;
        for (Account acc : accounts) {
            total += acc.balance();
        }
        long expected = accounts.length * 1000L;
        System.out.printf("  %-20s total=%,d (expected %,d) %s, timed out=%d, %d ms%n",
                label, total, expected, total == expected ? "OK" : "<-- MONEY CREATED/LOST", timedOut, ms);
    }
}
