package com.taskengine;

import com.taskengine.demo.Counter;
import com.taskengine.demo.Counters;
import com.taskengine.demo.Stock;
import com.taskengine.demo.Stocks;
import com.taskengine.demo.Tasks;
import com.taskengine.pool.ThreadPool;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Stage 3 demo 1: show two kinds of race condition running on our own thread pool,
 * then show the fixes. Results of the BROKEN versions vary from run to run.
 */
public class RaceConditionDemo {

    private static final int WORKERS = 8;

    public static void main(String[] args) throws InterruptedException {
        lostUpdates();
        checkThenAct();
    }

    /** Race type 1: read-modify-write ("lost update"). */
    private static void lostUpdates() throws InterruptedException {
        int tasks = 16;
        int perTask = 250_000;
        long expected = (long) tasks * perTask;

        System.out.printf("=== 1. Lost updates: %d tasks x %,d increments on %d workers (expected %,d) ===%n",
                tasks, perTask, WORKERS, expected);

        List<Counter> counters = List.of(
                new Counters.UnsafeCounter(),
                new Counters.VolatileCounter(),
                new Counters.SynchronizedCounter(),
                new Counters.LockedCounter(),
                new Counters.AtomicCounter());

        for (Counter counter : counters) {
            ThreadPool pool = new ThreadPool(WORKERS, false); // silent: no log noise
            long start = System.nanoTime();
            for (int i = 0; i < tasks; i++) {
                pool.submit(Tasks.of("inc-" + i, () -> {
                    for (int n = 0; n < perTask; n++) {
                        counter.increment();
                    }
                }));
            }
            pool.shutdown();
            pool.awaitTermination(); // join() => happens-before, main now sees final values
            long ms = (System.nanoTime() - start) / 1_000_000;

            long actual = counter.get();
            System.out.printf("  %-14s actual=%,12d  lost=%,10d  %s  (%d ms)%n",
                    counter.name(), actual, expected - actual,
                    actual == expected ? "OK" : "<-- RACE", ms);
        }
    }

    /** Race type 2: check-then-act. */
    private static void checkThenAct() throws InterruptedException {
        int units = 1000;
        int tasks = 100;
        int attemptsPerTask = 20; // 2000 attempts for 1000 units: exactly 1000 must succeed

        System.out.printf("%n=== 2. Check-then-act: %d units, %d attempts on %d workers ===%n",
                units, tasks * attemptsPerTask, WORKERS);

        List<Stock> stocks = List.of(
                new Stocks.UnsafeStock(units),
                new Stocks.SynchronizedStock(units),
                new Stocks.CasStock(units));

        for (Stock stock : stocks) {
            AtomicInteger sold = new AtomicInteger();
            ThreadPool pool = new ThreadPool(WORKERS, false);
            for (int i = 0; i < tasks; i++) {
                pool.submit(Tasks.of("buy-" + i, () -> {
                    for (int n = 0; n < attemptsPerTask; n++) {
                        if (stock.tryTake()) {
                            sold.incrementAndGet();
                        }
                    }
                }));
            }
            pool.shutdown();
            pool.awaitTermination();

            boolean ok = sold.get() == units && stock.remaining() == 0;
            System.out.printf("  %-24s sold=%4d (max %d)  remaining=%4d  %s%n",
                    stock.name(), sold.get(), units, stock.remaining(),
                    ok ? "OK" : "<-- OVERSOLD");
        }
    }
}
