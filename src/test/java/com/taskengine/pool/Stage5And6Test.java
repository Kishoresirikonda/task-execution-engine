package com.taskengine.pool;

import com.taskengine.monitor.ConsoleDashboard;
import com.taskengine.monitor.PoolMetrics;
import com.taskengine.monitor.PoolState;
import com.taskengine.monitor.TaskExecutionRecord;
import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class Stage5And6Test {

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
    void assignsUniqueIdsAndRecordsExecutionTimestamps() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(2, false);

        long id1 = pool.submitWithId(task("t1", () -> Thread.sleep(10)), TaskPriority.HIGH);
        long id2 = pool.submitWithId(task("t2", () -> Thread.sleep(10)), TaskPriority.MEDIUM);
        long id3 = pool.submitWithId(task("t3", () -> {
            throw new IllegalArgumentException("bad input");
        }), TaskPriority.LOW);

        assertEquals(List.of(1L, 2L, 3L), List.of(id1, id2, id3));

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        PoolMetrics metrics = pool.getMetrics();
        assertTrue(metrics.isConsistent());
        assertEquals(PoolState.TERMINATED, metrics.state());
        assertEquals(3, metrics.submitted());
        assertEquals(0, metrics.pending());
        assertEquals(0, metrics.running());
        assertEquals(2, metrics.completed());
        assertEquals(1, metrics.failed());
        assertEquals(0, metrics.cancelled());
        assertEquals(3, metrics.recentRecords().size());

        for (TaskExecutionRecord r : metrics.recentRecords()) {
            assertNotNull(r.submittedAt());
            assertNotNull(r.startedAt());
            assertNotNull(r.finishedAt());
            assertFalse(r.startedAt().isBefore(r.submittedAt()));
            assertFalse(r.finishedAt().isBefore(r.startedAt()));
            assertTrue(r.durationNanos() >= 0);
            if ("FAILED".equals(r.status())) {
                assertTrue(r.errorMessage().contains("IllegalArgumentException"));
            }
        }
    }

    @Test
    void gracefulShutdownDrainsRunningAndPendingTasksAndRejectsNewOnes() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger executed = new AtomicInteger();

        pool.submit(task("running", () -> {
            firstStarted.countDown();
            releaseFirst.await();
            executed.incrementAndGet();
        }), TaskPriority.HIGH);

        assertTrue(firstStarted.await(2, TimeUnit.SECONDS));

        // Submit pending tasks of mixed priorities before shutdown.
        for (int i = 0; i < 5; i++) {
            pool.submit(task("pending-low-" + i, executed::incrementAndGet), TaskPriority.LOW);
        }
        pool.submit(task("pending-med", executed::incrementAndGet), TaskPriority.MEDIUM);

        pool.shutdown();
        assertEquals(PoolState.SHUTTING_DOWN, pool.getPoolState());

        // New submissions must be rejected and counted.
        assertThrows(IllegalStateException.class,
                () -> pool.submit(task("after-shutdown", () -> { }), TaskPriority.HIGH));
        assertThrows(IllegalStateException.class,
                () -> pool.submit(task("after-shutdown-2", () -> { }), TaskPriority.LOW));

        // Timeout before releasing running task must return false.
        assertFalse(pool.awaitTermination(50, TimeUnit.MILLISECONDS));

        releaseFirst.countDown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(7, executed.get());
        PoolMetrics metrics = pool.getMetrics();
        assertTrue(metrics.isConsistent());
        assertEquals(7, metrics.submitted());
        assertEquals(7, metrics.completed());
        assertEquals(0, metrics.cancelled());
        assertEquals(2, metrics.rejected());
        assertEquals(PoolState.TERMINATED, metrics.state());
    }

    @Test
    void immediateShutdownCancelsPendingTasksAndInterruptsRunningTask() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        CountDownLatch runningStarted = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        AtomicInteger pendingRan = new AtomicInteger();

        pool.submit(task("blocker", () -> {
            runningStarted.countDown();
            try {
                Thread.sleep(5_000);
            } catch (InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
        }), TaskPriority.HIGH);

        assertTrue(runningStarted.await(2, TimeUnit.SECONDS));

        pool.submit(task("p1", pendingRan::incrementAndGet), TaskPriority.HIGH);
        pool.submit(task("p2", pendingRan::incrementAndGet), TaskPriority.MEDIUM);
        pool.submit(task("p3", pendingRan::incrementAndGet), TaskPriority.LOW);

        List<Task> unstarted = pool.shutdownNow();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        assertTrue(interrupted.get(), "running task should have been interrupted");
        assertEquals(0, pendingRan.get(), "pending tasks should not have run");
        assertEquals(3, unstarted.size());

        PoolMetrics metrics = pool.getMetrics();
        assertTrue(metrics.isConsistent());
        assertEquals(4, metrics.submitted());
        assertEquals(0, metrics.pending());
        assertEquals(0, metrics.running());
        assertEquals(0, metrics.completed());
        assertEquals(1, metrics.failed());
        assertEquals(3, metrics.cancelled());
        assertEquals(PoolState.TERMINATED, metrics.state());

        assertThrows(IllegalStateException.class,
                () -> pool.submit(task("late", () -> { }), TaskPriority.HIGH));
    }

    @Test
    void metricsStayInternallyConsistentUnderHeavyConcurrentLoad() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(4, false, Duration.ofMillis(15));
        int producers = 8;
        int tasksPerProducer = 625; // 5,000 total tasks
        int totalTasks = producers * tasksPerProducer;

        AtomicBoolean stopObserving = new AtomicBoolean();
        AtomicReference<PoolMetrics> inconsistentSnapshot = new AtomicReference<>();

        Thread observer = new Thread(() -> {
            while (!stopObserving.get()) {
                PoolMetrics snapshot = pool.getMetrics();
                if (!snapshot.isConsistent()) {
                    inconsistentSnapshot.compareAndSet(null, snapshot);
                    return;
                }
            }
        });
        observer.start();

        Set<Long> ids = ConcurrentHashMap.newKeySet();
        AtomicInteger expectedFailures = new AtomicInteger();
        TaskPriority[] priorities = TaskPriority.values();

        List<Thread> producerThreads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            int pid = p;
            producerThreads.add(new Thread(() -> {
                for (int i = 0; i < tasksPerProducer; i++) {
                    TaskPriority prio = priorities[(pid + i) % priorities.length];
                    boolean shouldFail = (i % 50 == 0);
                    if (shouldFail) {
                        expectedFailures.incrementAndGet();
                    }
                    long id = pool.submitWithId(task("p" + pid + "-t" + i, () -> {
                        if (shouldFail) {
                            throw new RuntimeException("simulated failure");
                        }
                    }), prio);
                    ids.add(id);
                }
            }));
        }
        producerThreads.forEach(Thread::start);
        for (Thread t : producerThreads) {
            t.join();
        }

        pool.shutdown();
        assertTrue(pool.awaitTermination(15, TimeUnit.SECONDS));
        stopObserving.set(true);
        observer.join();

        assertNull(inconsistentSnapshot.get(),
                () -> "observed inconsistent metrics snapshot: " + inconsistentSnapshot.get());
        assertEquals(totalTasks, ids.size(), "every accepted task must receive a unique ID");

        PoolMetrics finalMetrics = pool.getMetrics();
        assertTrue(finalMetrics.isConsistent());
        assertEquals(totalTasks, finalMetrics.submitted());
        assertEquals(0, finalMetrics.pending());
        assertEquals(0, finalMetrics.running());
        assertEquals(expectedFailures.get(), finalMetrics.failed());
        assertEquals(totalTasks - expectedFailures.get(), finalMetrics.completed());
        assertEquals(0, finalMetrics.cancelled());
        assertEquals(PoolState.TERMINATED, finalMetrics.state());
    }

    @Test
    void consoleDashboardFormatsSummaryAndHistory() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        pool.submit(task("ok-task", () -> { }), TaskPriority.HIGH);
        pool.submit(task("fail-task", () -> {
            throw new IllegalStateException("sample boom");
        }), TaskPriority.LOW);

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        String output = ConsoleDashboard.format(pool.getMetrics(), true);
        assertTrue(output.contains("TASK EXECUTION ENGINE DASHBOARD"));
        assertTrue(output.contains("Consistent : YES"));
        assertTrue(output.contains("ok-task"));
        assertTrue(output.contains("fail-task"));
        assertTrue(output.contains("COMPLETED"));
        assertTrue(output.contains("FAILED"));
        assertTrue(output.contains("sample boom"));
    }

    @Test
    void handlesShutdownEdgeCasesIdempotently() throws InterruptedException {
        // Empty pool graceful shutdown
        PriorityThreadPool emptyGraceful = new PriorityThreadPool(2, false);
        emptyGraceful.shutdown();
        emptyGraceful.shutdown(); // idempotent
        assertTrue(emptyGraceful.awaitTermination(5, TimeUnit.SECONDS));
        assertTrue(emptyGraceful.getMetrics().isConsistent());
        assertEquals(PoolState.TERMINATED, emptyGraceful.getPoolState());

        // Empty pool immediate shutdown
        PriorityThreadPool emptyImmediate = new PriorityThreadPool(2, false);
        assertTrue(emptyImmediate.shutdownNow().isEmpty());
        assertTrue(emptyImmediate.shutdownNow().isEmpty()); // idempotent
        assertTrue(emptyImmediate.awaitTermination(5, TimeUnit.SECONDS));
        assertTrue(emptyImmediate.getMetrics().isConsistent());
        assertEquals(PoolState.TERMINATED, emptyImmediate.getPoolState());
    }

    @Test
    void workersRecoverFromRepeatedExceptionsAndErrors() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        AtomicInteger succeeded = new AtomicInteger();

        for (int i = 0; i < 10; i++) {
            int idx = i;
            pool.submit(task("bad-" + idx, () -> {
                if (idx % 2 == 0) {
                    throw new IllegalStateException("runtime " + idx);
                }
                throw new AssertionError("error " + idx);
            }), TaskPriority.HIGH);
            pool.submit(task("good-" + idx, succeeded::incrementAndGet), TaskPriority.LOW);
        }

        pool.shutdown();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));

        assertEquals(10, succeeded.get());
        assertEquals(10, pool.getCompletedCount());
        assertEquals(10, pool.getFailedCount());
        assertTrue(pool.getMetrics().isConsistent());
    }
}
