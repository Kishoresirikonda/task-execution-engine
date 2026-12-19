package com.taskengine.benchmark;

import com.taskengine.pool.PriorityThreadPool;
import com.taskengine.pool.ThreadPool;
import com.taskengine.task.Task;
import com.taskengine.task.TaskPriority;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/**
 * Repeatable benchmark comparing:
 * <ol>
 *   <li>Custom FIFO {@link ThreadPool} (Stages 1–3)</li>
 *   <li>Custom {@link PriorityThreadPool} (Stages 4–5, aging disabled, mixed priorities)</li>
 *   <li>Java built-in {@link ExecutorService} ({@code Executors.newFixedThreadPool})</li>
 * </ol>
 *
 * <p>Core pool implementations are NOT altered for benchmarking. Heap numbers are
 * approximate JVM-level deltas (usedMemory before vs after run, after a best-effort GC
 * hint) and should be interpreted as rough indicators rather than exact allocation counts.</p>
 */
public final class ThreadPoolBenchmark {

    private static final int WARMUP_RUNS = 2;
    private static final int MEASURED_RUNS = 5;

    private static final LongAdder SINK = new LongAdder();

    private ThreadPoolBenchmark() {
    }

    private record Result(String impl, double avgMs, double throughput, double approxHeapMb) {
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println("============================================================================");
        System.out.println("TASK EXECUTION ENGINE BENCHMARK");
        System.out.printf("Java: %s | OS: %s %s | CPUs: %d | Warmup: %d | Runs: %d%n",
                System.getProperty("java.version"),
                System.getProperty("os.name"),
                System.getProperty("os.arch"),
                Runtime.getRuntime().availableProcessors(),
                WARMUP_RUNS,
                MEASURED_RUNS);
        System.out.println("============================================================================");

        runScenario("A: Scheduling overhead (50,000 no-op tasks, 4 threads)", 50_000, 4, Workload.NO_OP);
        runScenario("B: CPU-bound (20,000 sum(1..2000) tasks, 4 threads)", 20_000, 4, Workload.CPU);
        runScenario("C: Simulated I/O-bound (400 x 2ms sleep tasks, 8 threads)", 400, 8, Workload.IO);

        System.out.println("Sink checksum (prevents dead-code elimination): " + SINK.sum());
    }

    private enum Workload {
        NO_OP, CPU, IO
    }

    private static void runScenario(String title, int taskCount, int poolSize, Workload workload)
            throws InterruptedException {
        System.out.println("\n--- " + title + " ---");
        System.out.printf("%-26s | %10s | %14s | %15s%n",
                "Implementation", "Avg (ms)", "Throughput/s", "Approx Heap MB");
        System.out.println("---------------------------+------------+----------------+----------------");

        Result fifo = benchmark("Custom ThreadPool (FIFO)", taskCount, poolSize, workload, PoolKind.FIFO);
        Result priority = benchmark("Custom PriorityThreadPool", taskCount, poolSize, workload, PoolKind.PRIORITY);
        Result executor = benchmark("JDK FixedThreadPool", taskCount, poolSize, workload, PoolKind.EXECUTOR);

        for (Result r : new Result[]{fifo, priority, executor}) {
            System.out.printf("%-26s | %10.2f | %,14.0f | %15.2f%n",
                    r.impl(), r.avgMs(), r.throughput(), r.approxHeapMb());
        }
    }

    private enum PoolKind {
        FIFO, PRIORITY, EXECUTOR
    }

    private static Result benchmark(String label, int taskCount, int poolSize, Workload workload, PoolKind kind)
            throws InterruptedException {
        for (int i = 0; i < WARMUP_RUNS; i++) {
            executeOnce(taskCount, poolSize, workload, kind);
        }

        long totalNanos = 0L;
        double totalHeapMb = 0.0;
        for (int i = 0; i < MEASURED_RUNS; i++) {
            suggestGc();
            long memBefore = usedMemoryBytes();
            long start = System.nanoTime();
            executeOnce(taskCount, poolSize, workload, kind);
            long elapsed = System.nanoTime() - start;
            long memAfter = usedMemoryBytes();

            totalNanos += elapsed;
            totalHeapMb += Math.max(0L, memAfter - memBefore) / (1024.0 * 1024.0);
        }

        double avgMs = (totalNanos / (double) MEASURED_RUNS) / 1_000_000.0;
        double throughput = taskCount / (avgMs / 1000.0);
        double avgHeapMb = totalHeapMb / MEASURED_RUNS;
        return new Result(label, avgMs, throughput, avgHeapMb);
    }

    private static void executeOnce(int taskCount, int poolSize, Workload workload, PoolKind kind)
            throws InterruptedException {
        TaskPriority[] priorities = TaskPriority.values();
        switch (kind) {
            case FIFO -> {
                ThreadPool pool = new ThreadPool(poolSize, false);
                for (int i = 0; i < taskCount; i++) {
                    pool.submit(createTask(i, workload));
                }
                pool.shutdown();
                pool.awaitTermination();
            }
            case PRIORITY -> {
                PriorityThreadPool pool = new PriorityThreadPool(poolSize, false);
                for (int i = 0; i < taskCount; i++) {
                    pool.submit(createTask(i, workload), priorities[i % priorities.length]);
                }
                pool.shutdown();
                pool.awaitTermination();
            }
            case EXECUTOR -> {
                ExecutorService executor = Executors.newFixedThreadPool(poolSize);
                for (int i = 0; i < taskCount; i++) {
                    Task task = createTask(i, workload);
                    executor.execute(() -> {
                        try {
                            task.execute();
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
                }
                executor.shutdown();
                if (!executor.awaitTermination(60, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("ExecutorService did not terminate in time");
                }
            }
        }
    }

    private static Task createTask(int index, Workload workload) {
        return new Task() {
            @Override
            public String getName() {
                return "t-" + index;
            }

            @Override
            public void execute() throws InterruptedException {
                switch (workload) {
                    case NO_OP -> SINK.increment();
                    case CPU -> {
                        long sum = 0;
                        for (int i = 1; i <= 2_000; i++) {
                            sum += i;
                        }
                        SINK.add(sum);
                    }
                    case IO -> {
                        Thread.sleep(2);
                        SINK.increment();
                    }
                }
            }
        };
    }

    private static void suggestGc() throws InterruptedException {
        System.gc();
        Thread.sleep(50);
    }

    private static long usedMemoryBytes() {
        Runtime rt = Runtime.getRuntime();
        return rt.totalMemory() - rt.freeMemory();
    }
}
