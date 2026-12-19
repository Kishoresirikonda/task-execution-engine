package com.taskengine.pool;

import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class PriorityThreadPoolTest {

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
    void executesHigherPriorityBeforeLowerAndPreservesFifoWithinPriority() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        List<String> order = Collections.synchronizedList(new ArrayList<>());

        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);

        pool.submit(task("blocker", () -> {
            blockerStarted.countDown();
            releaseBlocker.await();
        }), TaskPriority.LOW);
        assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

        pool.submit(task("low-1", () -> order.add("low-1")), TaskPriority.LOW);
        pool.submit(task("med-1", () -> order.add("med-1")), TaskPriority.MEDIUM);
        pool.submit(task("high-1", () -> order.add("high-1")), TaskPriority.HIGH);
        pool.submit(task("low-2", () -> order.add("low-2")), TaskPriority.LOW);
        pool.submit(task("high-2", () -> order.add("high-2")), TaskPriority.HIGH);
        pool.submit(task("med-2", () -> order.add("med-2")), TaskPriority.MEDIUM);

        releaseBlocker.countDown();
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(List.of("high-1", "high-2", "med-1", "med-2", "low-1", "low-2"), order);
        assertEquals(7, pool.getSubmittedCount());
        assertEquals(7, pool.getCompletedCount());
        assertEquals(0, pool.getFailedCount());
        assertEquals(0, pool.getQueueSize());
    }

    @Test
    void defaultSubmitUsesMediumPriority() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        List<String> order = Collections.synchronizedList(new ArrayList<>());

        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);

        pool.submit(task("blocker", () -> {
            blockerStarted.countDown();
            releaseBlocker.await();
        }), TaskPriority.LOW);
        assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

        pool.submit(task("low", () -> order.add("low")), TaskPriority.LOW);
        pool.submit(task("default-med", () -> order.add("default-med")));
        pool.submit(task("high", () -> order.add("high")), TaskPriority.HIGH);

        releaseBlocker.countDown();
        pool.shutdown();
        pool.awaitTermination();

        assertEquals(List.of("high", "default-med", "low"), order);
    }

    @Test
    void comparatorAndPromoteByDoNotOverflowOnExtremeValues() {
        Task noop = task("noop", () -> { });
        ScheduledTask minSeq = ScheduledTask.of(noop, TaskPriority.MEDIUM, Long.MIN_VALUE, 0L);
        ScheduledTask maxSeq = ScheduledTask.of(noop, TaskPriority.MEDIUM, Long.MAX_VALUE, 0L);

        // Subtraction (minSeq - maxSeq) would overflow to +1, wrongly ranking maxSeq ahead of minSeq.
        assertTrue(ScheduledTask.PRIORITY_FIFO_COMPARATOR.compare(minSeq, maxSeq) < 0);
        assertTrue(ScheduledTask.PRIORITY_FIFO_COMPARATOR.compare(maxSeq, minSeq) > 0);
        assertEquals(0, ScheduledTask.PRIORITY_FIFO_COMPARATOR.compare(minSeq, minSeq));

        // Poison pill must always sort after even the lowest-priority real task.
        ScheduledTask low = ScheduledTask.of(noop, TaskPriority.LOW, Long.MAX_VALUE, 0L);
        ScheduledTask pill = ScheduledTask.poisonPill(noop, 0L, 0L);
        assertTrue(low.compareTo(pill) < 0);
        assertTrue(pill.compareTo(low) > 0);

        // Huge step counts must saturate at HIGH instead of overflowing.
        assertEquals(TaskPriority.HIGH, TaskPriority.LOW.promoteBy(Long.MAX_VALUE));
        assertEquals(TaskPriority.HIGH, TaskPriority.MEDIUM.promoteBy(Long.MAX_VALUE));
        assertEquals(TaskPriority.MEDIUM, TaskPriority.LOW.promoteBy(1L));
        assertEquals(TaskPriority.LOW, TaskPriority.LOW.promoteBy(0L));
        assertEquals(TaskPriority.LOW, TaskPriority.LOW.promoteBy(-5L));
    }

    @Test
    void shutdownDrainsLowPriorityTasksBeforeWorkersExit() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(2, false);
        AtomicInteger lowCompleted = new AtomicInteger();

        for (int i = 0; i < 20; i++) {
            pool.submit(task("low-" + i, lowCompleted::incrementAndGet), TaskPriority.LOW);
        }
        pool.submit(task("high", () -> { }), TaskPriority.HIGH);

        pool.shutdown();
        pool.awaitTermination();

        assertEquals(20, lowCompleted.get());
        assertEquals(21, pool.getCompletedCount());
        assertEquals(List.of(Thread.State.TERMINATED, Thread.State.TERMINATED), pool.getWorkerStates());
    }

    @Test
    void agingPreventsStarvationByPromotingWaitingLowTasks() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false, Duration.ofMillis(80));
        List<String> order = Collections.synchronizedList(new ArrayList<>());

        CountDownLatch blockerStarted = new CountDownLatch(1);
        CountDownLatch releaseBlocker = new CountDownLatch(1);

        pool.submit(task("blocker", () -> {
            blockerStarted.countDown();
            releaseBlocker.await();
        }), TaskPriority.LOW);
        assertTrue(blockerStarted.await(2, TimeUnit.SECONDS));

        pool.submit(task("old-low", () -> order.add("old-low")), TaskPriority.LOW);
        Thread.sleep(220); // >= 2 aging intervals (160ms): old-low ages LOW -> HIGH
        pool.submit(task("new-high", () -> order.add("new-high")), TaskPriority.HIGH);

        releaseBlocker.countDown();
        pool.shutdown();
        pool.awaitTermination();

        // Because old-low aged to HIGH and kept its earlier sequence number, it runs first.
        assertEquals(List.of("old-low", "new-high"), order);
        assertTrue(pool.getPromotedCount() >= 1, "expected at least one aging promotion");
    }

    @Test
    void alreadyRunningLowTaskCompletesBeforeNewlySubmittedHighTask() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        List<String> events = Collections.synchronizedList(new ArrayList<>());

        CountDownLatch lowRunning = new CountDownLatch(1);
        pool.submit(task("running-low", () -> {
            events.add("low-start");
            lowRunning.countDown();
            Thread.sleep(150);
            events.add("low-end");
        }), TaskPriority.LOW);

        assertTrue(lowRunning.await(2, TimeUnit.SECONDS));
        pool.submit(task("urgent-high", () -> events.add("high-start")), TaskPriority.HIGH);

        pool.shutdown();
        pool.awaitTermination();

        assertEquals(List.of("low-start", "low-end", "high-start"), events);
    }

    @Test
    void concurrentProducersAndAgingExecuteEveryTaskExactlyOnce() throws InterruptedException {
        PriorityThreadPool pool = new PriorityThreadPool(4, false, Duration.ofMillis(20));
        int producers = 4;
        int perProducer = 100;
        int total = producers * perProducer;
        Set<String> executed = ConcurrentHashMap.newKeySet();
        TaskPriority[] priorities = TaskPriority.values();

        List<Thread> threads = new ArrayList<>();
        for (int p = 0; p < producers; p++) {
            int producerId = p;
            threads.add(new Thread(() -> {
                for (int i = 0; i < perProducer; i++) {
                    String id = producerId + "-" + i;
                    TaskPriority priority = priorities[(producerId + i) % priorities.length];
                    pool.submit(task(id, () -> executed.add(id)), priority);
                }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread t : threads) {
            t.join();
        }

        pool.shutdown();
        pool.awaitTermination();

        assertEquals(total, executed.size());
        assertEquals(total, pool.getSubmittedCount());
        assertEquals(total, pool.getCompletedCount());
        assertEquals(0, pool.getFailedCount());
        assertEquals(0, pool.getActiveCount());
        assertEquals(0, pool.getQueueSize());
    }

    @Test
    void workerSurvivesExceptionsAndRejectsInvalidArguments() throws InterruptedException {
        assertThrows(IllegalArgumentException.class, () -> new PriorityThreadPool(0));
        assertThrows(IllegalArgumentException.class,
                () -> new PriorityThreadPool(1, false, Duration.ofMillis(-1)));

        PriorityThreadPool pool = new PriorityThreadPool(1, false);
        assertThrows(NullPointerException.class, () -> pool.submit(null, TaskPriority.HIGH));
        assertThrows(NullPointerException.class, () -> pool.submit(task("t", () -> { }), null));

        AtomicInteger okCount = new AtomicInteger();
        pool.submit(task("boom-err", () -> {
            throw new AssertionError("boom");
        }), TaskPriority.HIGH);
        pool.submit(task("ok", okCount::incrementAndGet), TaskPriority.LOW);

        pool.shutdown();
        pool.awaitTermination();

        assertEquals(1, okCount.get());
        assertEquals(1, pool.getFailedCount());
        assertEquals(1, pool.getCompletedCount());
        assertThrows(IllegalStateException.class, () -> pool.submit(task("late", () -> { }), TaskPriority.HIGH));
    }
}
