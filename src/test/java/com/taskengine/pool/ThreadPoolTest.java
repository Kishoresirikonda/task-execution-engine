package com.taskengine.pool;

import com.taskengine.task.Task;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ThreadPoolTest {

    /** Lets tests write tasks as lambdas. */
    @FunctionalInterface
    private interface Body {
        void run() throws Exception;
    }

    private static Task task(String name, Body body) {
        return new Task() {
            @Override
            public String getName() {
                return name;
            }

            @Override
            public void execute() throws Exception {
                body.run();
            }
        };
    }

    @Test
    void executesEverySubmittedTask() throws InterruptedException {
        ThreadPool pool = new ThreadPool(4);
        AtomicInteger counter = new AtomicInteger();

        for (int i = 0; i < 100; i++) {
            pool.submit(task("t" + i, counter::incrementAndGet));
        }
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(100, counter.get());
        assertEquals(100, pool.getCompletedCount());
        assertEquals(0, pool.getFailedCount());
        assertEquals(0, pool.getQueueSize());
    }

    @Test
    void neverUsesMoreThanPoolSizeThreads() throws InterruptedException {
        ThreadPool pool = new ThreadPool(3);
        Set<String> threadNames = ConcurrentHashMap.newKeySet();

        for (int i = 0; i < 30; i++) {
            pool.submit(task("t" + i, () -> {
                threadNames.add(Thread.currentThread().getName());
                Thread.sleep(10);
            }));
        }
        pool.shutdown();
        pool.awaitTermination();

        assertFalse(threadNames.isEmpty());
        assertTrue(threadNames.size() <= 3, "used threads: " + threadNames);
    }

    @Test
    void tasksRunConcurrently() throws InterruptedException {
        ThreadPool pool = new ThreadPool(3);
        CountDownLatch allArrived = new CountDownLatch(3);
        AtomicInteger passed = new AtomicInteger();

        // Each task waits until all 3 are running at the same time.
        // If the pool ran tasks one at a time, none would ever pass.
        for (int i = 0; i < 3; i++) {
            pool.submit(task("t" + i, () -> {
                allArrived.countDown();
                if (allArrived.await(2, TimeUnit.SECONDS)) {
                    passed.incrementAndGet();
                }
            }));
        }
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(3, passed.get());
    }

    @Test
    void failingTaskDoesNotKillTheWorker() throws InterruptedException {
        ThreadPool pool = new ThreadPool(1); // a single worker must survive the failure
        AtomicInteger ran = new AtomicInteger();

        pool.submit(task("bad", () -> {
            throw new IllegalStateException("boom");
        }));
        pool.submit(task("good", ran::incrementAndGet));
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(1, ran.get());
        assertEquals(1, pool.getFailedCount());
        assertEquals(1, pool.getCompletedCount());
    }

    @Test
    void idleWorkersWaitAndWakeUpWhenWorkArrives() throws InterruptedException {
        ThreadPool pool = new ThreadPool(2);
        Thread.sleep(200); // queue is empty: workers should be blocked, not spinning

        assertEquals(List.of(Thread.State.WAITING, Thread.State.WAITING), pool.getWorkerStates());

        CountDownLatch ran = new CountDownLatch(1);
        pool.submit(task("late", ran::countDown));
        assertTrue(ran.await(2, TimeUnit.SECONDS), "idle worker did not wake up");

        pool.shutdown();
        pool.awaitTermination();
    }

    @Test
    void shutdownTerminatesAllWorkers() throws InterruptedException {
        ThreadPool pool = new ThreadPool(3);
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(List.of(Thread.State.TERMINATED, Thread.State.TERMINATED, Thread.State.TERMINATED),
                pool.getWorkerStates());
    }

    @Test
    void submitAfterShutdownIsRejected() throws InterruptedException {
        ThreadPool pool = new ThreadPool(1);
        pool.shutdown();
        pool.awaitTermination();

        assertThrows(IllegalStateException.class, () -> pool.submit(task("late", () -> { })));
    }

    @Test
    void rejectsInvalidArguments() throws InterruptedException {
        assertThrows(IllegalArgumentException.class, () -> new ThreadPool(0));

        ThreadPool pool = new ThreadPool(1);
        assertThrows(NullPointerException.class, () -> pool.submit(null));
        pool.shutdown();
        pool.awaitTermination();
    }
}
