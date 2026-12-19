package com.taskengine.pool;

import com.taskengine.demo.Tasks;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Concurrent stress tests for the pool itself. Stress tests cannot PROVE absence of races,
 * but they make rare interleavings common: many threads, a start gate so everyone begins
 * at once, large iteration counts, and exact assertions on invariants.
 */
class ThreadPoolConcurrencyTest {

    @Test
    void manyProducersManyWorkers_everyTaskRunsExactlyOnce() throws Exception {
        final int producers = 8;
        final int tasksPerProducer = 5_000;
        final int total = producers * tasksPerProducer;

        ThreadPool pool = new ThreadPool(8, false);
        AtomicIntegerArray runs = new AtomicIntegerArray(total); // runs[id] = times task id ran
        ConcurrentLinkedQueue<Throwable> producerErrors = new ConcurrentLinkedQueue<>();
        CountDownLatch startGate = new CountDownLatch(1);

        List<Thread> threads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            final int base = p * tasksPerProducer;
            Thread t = new Thread(() -> {
                try {
                    startGate.await(); // all producers start at the same instant
                    for (int i = 0; i < tasksPerProducer; i++) {
                        final int id = base + i;
                        pool.submit(Tasks.of("t" + id, () -> runs.incrementAndGet(id)));
                    }
                } catch (Throwable e) {
                    producerErrors.add(e);
                }
            }, "producer-" + p);
            threads.add(t);
            t.start();
        }
        startGate.countDown();
        for (Thread t : threads) {
            t.join();
        }
        pool.shutdown();
        pool.awaitTermination();

        assertTrue(producerErrors.isEmpty(), "producers failed: " + producerErrors);
        for (int id = 0; id < total; id++) {
            assertEquals(1, runs.get(id), "task " + id + " ran the wrong number of times");
        }
        assertEquals(total, pool.getSubmittedCount());
        assertEquals(total, pool.getCompletedCount());
        assertEquals(0, pool.getFailedCount());
        assertEquals(0, pool.getActiveCount());
        assertEquals(0, pool.getQueueSize());
    }

    /**
     * Targets the check-then-act race in submit()/shutdown(). Invariant: a submit() that
     * returned normally MUST be executed; a submit() that threw MUST NOT be. Without
     * lifecycleLock a task can slip in behind the poison pills and be silently lost.
     */
    @Test
    void shutdownRacingWithSubmitters_noAcceptedTaskIsLost() throws Exception {
        for (int round = 0; round < 100; round++) {
            ThreadPool pool = new ThreadPool(4, false);
            AtomicInteger accepted = new AtomicInteger();
            AtomicInteger executed = new AtomicInteger();
            CountDownLatch startGate = new CountDownLatch(1);

            List<Thread> producers = new ArrayList<>();
            for (int p = 0; p < 4; p++) {
                Thread t = new Thread(() -> {
                    try {
                        startGate.await();
                    } catch (InterruptedException e) {
                        return;
                    }
                    for (int i = 0; i < 50_000; i++) {
                        try {
                            pool.submit(Tasks.of("t", executed::incrementAndGet));
                            accepted.incrementAndGet();
                        } catch (IllegalStateException shutDown) {
                            return; // rejected: this task must never run
                        }
                    }
                });
                producers.add(t);
                t.start();
            }
            startGate.countDown();
            Thread.sleep(round % 4); // 0..3 ms: shutdown lands at varying moments mid-submission
            pool.shutdown();
            for (Thread t : producers) {
                t.join();
            }
            pool.awaitTermination();

            assertEquals(accepted.get(), executed.get(),
                    "round " + round + ": accepted tasks that never ran (or rejected ones that did)");
            assertEquals(accepted.get(), pool.getSubmittedCount());
            assertEquals(0, pool.getQueueSize(), "round " + round + ": tasks left behind in the queue");
        }
    }

    /**
     * Observers must never see completed+failed > submitted. This holds only because
     * (a) submit() increments BEFORE enqueueing and (b) this reader reads completed/failed
     * FIRST and submitted LAST (submitted only grows, so a later read can only be larger).
     */
    @Test
    void statsNeverShowMoreFinishedThanSubmittedWhileRunning() throws Exception {
        ThreadPool pool = new ThreadPool(4, false);
        AtomicBoolean producing = new AtomicBoolean(true);
        AtomicBoolean violated = new AtomicBoolean();

        Thread sampler = new Thread(() -> {
            while (producing.get()) {
                long finished = pool.getCompletedCount() + pool.getFailedCount(); // read this FIRST
                long submitted = pool.getSubmittedCount();                         // ...and this LAST
                if (finished > submitted) {
                    violated.set(true);
                }
            }
        });
        sampler.start();

        for (int i = 0; i < 100_000; i++) {
            pool.submit(Tasks.of("t", () -> { }));
        }
        pool.shutdown();
        pool.awaitTermination();
        producing.set(false);
        sampler.join();

        assertFalse(violated.get(), "observed completed+failed > submitted");
        assertEquals(100_000, pool.getSubmittedCount());
        assertEquals(100_000, pool.getCompletedCount() + pool.getFailedCount());
    }

    @Test
    void neverMoreConcurrentTasksThanWorkers() throws Exception {
        final int workers = 4;
        ThreadPool pool = new ThreadPool(workers, false);
        AtomicInteger running = new AtomicInteger();
        AtomicInteger maxRunning = new AtomicInteger();
        AtomicInteger maxActiveObserved = new AtomicInteger();

        for (int i = 0; i < 60; i++) {
            pool.submit(Tasks.of("t" + i, () -> {
                int now = running.incrementAndGet();
                maxRunning.accumulateAndGet(now, Math::max); // atomic "max so far"
                maxActiveObserved.accumulateAndGet(pool.getActiveCount(), Math::max);
                Thread.sleep(5);
                running.decrementAndGet();
            }));
        }
        pool.shutdown();
        pool.awaitTermination();

        assertTrue(maxRunning.get() <= workers, "ran " + maxRunning.get() + " tasks at once");
        assertTrue(maxActiveObserved.get() <= workers, "activeCount reached " + maxActiveObserved.get());
        assertTrue(maxRunning.get() >= 2, "tasks never overlapped, so nothing was really tested");
        assertEquals(0, pool.getActiveCount());
    }

    @Test
    void activeCountReflectsTasksRunningRightNow() throws Exception {
        ThreadPool pool = new ThreadPool(3, false);
        CountDownLatch release = new CountDownLatch(1);

        for (int i = 0; i < 3; i++) {
            pool.submit(Tasks.of("blocked-" + i, () -> release.await(5, TimeUnit.SECONDS)));
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (pool.getActiveCount() < 3 && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertEquals(3, pool.getActiveCount());

        release.countDown();
        pool.shutdown();
        pool.awaitTermination();
        assertEquals(0, pool.getActiveCount(), "gauge leaked");
    }

    @Test
    void errorInsideTaskDoesNotKillWorkerOrLeakActiveCount() throws Exception {
        ThreadPool pool = new ThreadPool(1, false); // one worker: if it died, later tasks would never run
        AtomicInteger ran = new AtomicInteger();

        pool.submit(Tasks.of("error", () -> {
            throw new AssertionError("boom"); // an Error, not an Exception
        }));
        pool.submit(Tasks.of("after", ran::incrementAndGet));
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(1, ran.get());
        assertEquals(1, pool.getFailedCount());
        assertEquals(1, pool.getCompletedCount());
        assertEquals(0, pool.getActiveCount());
    }
}
