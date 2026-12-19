package com.taskengine.demo;

import com.taskengine.pool.ThreadPool;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** Stress tests for the shared-resource examples (counters, stock, accounts). */
class SharedStateSafetyTest {

    private static final int WORKERS = 8;

    private static long hammer(Counter counter, int tasks, int perTask) throws InterruptedException {
        ThreadPool pool = new ThreadPool(WORKERS, false);
        for (int i = 0; i < tasks; i++) {
            pool.submit(Tasks.of("inc-" + i, () -> {
                for (int n = 0; n < perTask; n++) {
                    counter.increment();
                }
            }));
        }
        pool.shutdown();
        pool.awaitTermination();
        return counter.get();
    }

    @Test
    void correctCountersNeverLoseAnUpdate() throws Exception {
        int tasks = 16;
        int perTask = 50_000;
        for (Counter c : List.of(new Counters.SynchronizedCounter(),
                new Counters.LockedCounter(), new Counters.AtomicCounter())) {
            assertEquals((long) tasks * perTask, hammer(c, tasks, perTask), c.name() + " lost updates");
        }
    }

    @Test
    void brokenCountersCanOnlyLoseUpdatesNeverInventThem() throws Exception {
        int tasks = 16;
        int perTask = 50_000;
        long expected = (long) tasks * perTask;
        // We do NOT assert that they lose updates: on a single core or with unlucky timing they
        // may not, and a flaky test is worse than none. We assert the only guaranteed property.
        for (Counter c : List.of(new Counters.UnsafeCounter(), new Counters.VolatileCounter())) {
            long actual = hammer(c, tasks, perTask);
            assertTrue(actual > 0 && actual <= expected, c.name() + " = " + actual);
        }
    }

    @Test
    void correctStocksNeverOversell() throws Exception {
        for (Stock stock : List.of(new Stocks.SynchronizedStock(1000), new Stocks.CasStock(1000))) {
            AtomicInteger sold = new AtomicInteger();
            ThreadPool pool = new ThreadPool(WORKERS, false);
            for (int i = 0; i < 100; i++) {
                pool.submit(Tasks.of("buy-" + i, () -> {
                    for (int n = 0; n < 20; n++) {
                        if (stock.tryTake()) {
                            sold.incrementAndGet();
                        }
                    }
                }));
            }
            pool.shutdown();
            pool.awaitTermination();

            assertEquals(1000, sold.get(), stock.name() + " sold wrong amount");
            assertEquals(0, stock.remaining(), stock.name());
        }
    }

    private static long totalOf(Account[] accounts) {
        long total = 0;
        for (Account a : accounts) {
            total += a.balance();
        }
        return total;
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
        int to = (from + 1 + r.nextInt(accounts.length - 1)) % accounts.length;
        return new Account[]{accounts[from], accounts[to]};
    }

    /** If lock ordering were wrong this would deadlock; the timeout turns a hang into a failure. */
    @Test
    void orderedTransfersConserveMoneyAndNeverDeadlock() {
        Account[] accounts = newAccounts(4);
        assertTimeoutPreemptively(Duration.ofSeconds(30), () -> {
            ThreadPool pool = new ThreadPool(WORKERS, false);
            for (int i = 0; i < 20_000; i++) {
                pool.submit(Tasks.of("tx-" + i, () -> {
                    Account[] pair = randomPair(accounts);
                    Transfers.transferOrdered(pair[0], pair[1], 5);
                }));
            }
            pool.shutdown();
            pool.awaitTermination();
        });
        assertEquals(4000, totalOf(accounts));
    }

    @Test
    void tryLockTransfersConserveMoneyAndNeverDeadlock() {
        Account[] accounts = newAccounts(4);
        AtomicInteger succeeded = new AtomicInteger();
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            ThreadPool pool = new ThreadPool(WORKERS, false);
            for (int i = 0; i < 20_000; i++) {
                pool.submit(Tasks.of("tx-" + i, () -> {
                    Account[] pair = randomPair(accounts);
                    if (Transfers.transferTryLock(pair[0], pair[1], 5, 5_000)) {
                        succeeded.incrementAndGet();
                    }
                }));
            }
            pool.shutdown();
            pool.awaitTermination();
        });
        assertTrue(succeeded.get() > 0);
        assertEquals(4000, totalOf(accounts)); // holds whether a transfer succeeded or timed out
    }

    /**
     * Proves the deadlock demo is real AND that we can detect it programmatically. The two
     * threads are daemons and stay stuck until the test JVM exits, which is harmless here.
     */
    @Test
    void naiveOppositeTransfersDeadlockAndAreDetected() throws Exception {
        Account a = new Account(101, 1000);
        Account b = new Account(102, 1000);
        Thread t1 = new Thread(() -> Transfers.transferNaive(a, b, 1, 200), "deadlock-A-to-B");
        Thread t2 = new Thread(() -> Transfers.transferNaive(b, a, 1, 200), "deadlock-B-to-A");
        t1.setDaemon(true);
        t2.setDaemon(true);
        t1.start();
        t2.start();

        ThreadMXBean mx = ManagementFactory.getThreadMXBean();
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        long[] stuck = null;
        while (stuck == null && System.nanoTime() < deadline) {
            Thread.sleep(50);
            stuck = mx.findDeadlockedThreads();
        }
        assertNotNull(stuck, "expected a deadlock but none was detected");
        assertTrue(stuck.length >= 2);
    }
}
