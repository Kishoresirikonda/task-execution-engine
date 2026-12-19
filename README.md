# Custom Multithreaded Task Execution Engine

A Java 21 project built incrementally across **six stages** to demonstrate multithreading, thread pools, concurrency safety, priority-based scheduling with starvation prevention, atomic monitoring and lifecycle management, JUnit 5 testing, and benchmarking against Java's built-in `ExecutorService`.

---

## Project Overview

Rather than treating `ExecutorService` as a black box, this engine builds the same core abstractions from first principles:

- **Stage 1 — Foundations:** `Task` abstraction, `ComputeTask`, `SleepTask`, `FailingTask`, and standalone `WorkerThread` execution.
- **Stage 2 — Fixed-Size Thread Pool:** `ThreadPool` backed by a `LinkedBlockingQueue`, graceful poison-pill shutdown, and failure-isolated worker loops.
- **Stage 3 — Concurrency Safety:** Race condition and deadlock demonstrations (`RaceConditionDemo`, `DeadlockDemo`), safe shared-state patterns, `lifecycleLock` check-then-act protection, `submittedCount` / `activeCount` tracking, and `catch (Throwable)` resilience.
- **Stage 4 — Priority Scheduling:** `TaskPriority` (`HIGH`, `MEDIUM`, `LOW`), `ScheduledTask` (immutable, overflow-safe `Comparable` + `Comparator`), `PriorityTaskQueue` backed by `PriorityBlockingQueue`, FIFO tie-breaking, and optional priority aging to prevent starvation.
- **Stage 5 — Monitoring, Error Handling & Lifecycle Management:** Unique 1-based task IDs, execution timestamps (`submittedAt`, `startedAt`, `finishedAt`), atomic `PoolMonitor` snapshots (`submitted == pending + running + completed + failed + cancelled`), graceful `shutdown()` vs immediate `shutdownNow()`, timed `awaitTermination(timeout, unit)`, and a formatted `ConsoleDashboard`.
- **Stage 6 — Testing, Benchmarking & Documentation:** Comprehensive JUnit 5 suite (35 tests), repeatable benchmark harness (`ThreadPoolBenchmark`) against `Executors.newFixedThreadPool`, and this documentation.

---

## Final Architecture

```mermaid
flowchart TD
    Producers["Producer Threads"] -->|"submit(task, priority)"| Pool["PriorityThreadPool"]
    Pool -->|"synchronized lifecycleLock"| State["Lifecycle State & Unique Task ID"]
    State -->|"onSubmitted / onRejected"| Monitor["PoolMonitor (Atomic Snapshots)"]
    State -->|"enqueue(id, task, priority)"| Queue["PriorityTaskQueue (PriorityBlockingQueue + ReentrantLock)"]

    Queue -->|"promoteStarvedTasks (aging)"| Queue
    Queue -->|"take() (HIGH > MEDIUM > LOW, FIFO ties)"| Workers["Worker Threads (priority-worker-1..N)"]

    Workers -->|"onStarted"| Monitor
    Workers -->|"execute()"| Task["Task (Compute / Sleep / Failing / Custom)"]
    Workers -->|"onCompleted / onFailed (timestamps + duration)"| Monitor
    Pool -->|"shutdownNow(): drainPendingTasks() + interrupt()"| Queue
    Pool -->|"getMetrics() / printDashboard()"| Dashboard["ConsoleDashboard"]
    Monitor --> Dashboard
```

---

## Features

- **Two thread pool implementations** (Stage 1–3 `ThreadPool` preserved unchanged alongside Stage 4–5 `PriorityThreadPool`).
- **Priority scheduling** (`HIGH`, `MEDIUM`, `LOW`) with **FIFO ordering** within each priority tier.
- **Overflow-safe ordering** using `Integer.compare`, `Long.compare`, `AtomicLong` sequence numbers, and `long`-based priority promotion math.
- **Starvation prevention** via configurable priority aging (`LOW -> MEDIUM -> HIGH`) without mutating heap elements in place.
- **Poison-pill shutdown ordering** — poison pills always sort behind every real task so graceful shutdown drains `HIGH`, `MEDIUM`, and `LOW` work before workers exit.
- **Worker fault isolation** — `Exception` and `Error` thrown by a task are caught, logged, recorded with error details, and never kill the worker thread.
- **Consistent monitoring** — `PoolMonitor` guards all state transitions and `snapshot()` under one lock so `submitted == pending + running + completed + failed + cancelled` holds on every snapshot, even under heavy concurrent load.
- **Task metadata** — unique monotonic IDs (`#1`, `#2`, ...), submission/start/finish timestamps, duration stats (`avg` / `min` / `max`), and bounded recent execution history (last 50 tasks).
- **Graceful & immediate shutdown** — `shutdown()`, `shutdownNow()`, idempotent repeated calls, and timed `awaitTermination(timeout, unit)`.
- **Console monitoring dashboard** — formatted summary table with pool state, counters, consistency check, latency summary, and recent task records.

---

## Technology Stack

- **Language:** Java 21 (`maven.compiler.release=21`)
- **Build tool:** Apache Maven (with `exec-maven-plugin:3.5.0` and `maven-surefire-plugin:3.2.5`)
- **Testing:** JUnit Jupiter `5.10.2` (test scope only; zero runtime dependencies)
- **Concurrency primitives:** `Thread`, `Runnable`, `LinkedBlockingQueue`, `PriorityBlockingQueue`, `ReentrantLock`, `Condition`, `AtomicLong`, `AtomicInteger`, `synchronized`

---

## Project Structure

```text
task-execution-engine/
├── pom.xml
├── README.md
└── src/
    ├── main/java/com/taskengine/
    │   ├── Main.java                       # Stage 1 demo
    │   ├── PoolDemo.java                   # Stage 2 demo
    │   ├── RaceConditionDemo.java          # Stage 3 race condition demo
    │   ├── DeadlockDemo.java               # Stage 3 deadlock demo
    │   ├── PrioritySchedulingDemo.java     # Stage 4 priority, non-preemption & aging demo
    │   ├── MonitoringDashboardDemo.java    # Stage 5 dashboard & shutdown demo
    │   ├── benchmark/
    │   │   └── ThreadPoolBenchmark.java    # Stage 6 benchmark vs ExecutorService
    │   ├── demo/                           # Stage 3 shared-state examples
    │   │   ├── Account.java
    │   │   ├── Counter.java
    │   │   ├── Counters.java
    │   │   ├── Stock.java
    │   │   ├── Stocks.java
    │   │   ├── Tasks.java
    │   │   └── Transfers.java
    │   ├── monitor/                        # Stage 5 monitoring & dashboard
    │   │   ├── ConsoleDashboard.java
    │   │   ├── PoolMetrics.java
    │   │   ├── PoolMonitor.java
    │   │   ├── PoolState.java
    │   │   └── TaskExecutionRecord.java
    │   ├── pool/                           # Stage 2–5 pool & queue classes
    │   │   ├── PriorityTaskQueue.java
    │   │   ├── PriorityThreadPool.java
    │   │   ├── ScheduledTask.java
    │   │   └── ThreadPool.java
    │   ├── task/                           # Task contract & built-in tasks
    │   │   ├── ComputeTask.java
    │   │   ├── FailingTask.java
    │   │   ├── SleepTask.java
    │   │   ├── Task.java
    │   │   └── TaskPriority.java
    │   └── worker/
    │       └── WorkerThread.java
    └── test/java/com/taskengine/
        ├── demo/
        │   └── SharedStateSafetyTest.java
        └── pool/
            ├── PriorityThreadPoolTest.java
            ├── Stage5And6Test.java
            ├── ThreadPoolConcurrencyTest.java
            └── ThreadPoolTest.java
```

---

## How to Run

### Build and compile
```bash
mvn compile
```
*(If `mvn` is not on your `PATH`, use IntelliJ's bundled Maven or `./mvnw` if configured.)*

### Run demos
```bash
# Stage 1 - standalone worker threads
java -cp target/classes com.taskengine.Main

# Stage 2 - fixed-size FIFO thread pool
java -cp target/classes com.taskengine.PoolDemo

# Stage 3 - concurrency bugs & fixes
java -cp target/classes com.taskengine.RaceConditionDemo
java -cp target/classes com.taskengine.DeadlockDemo

# Stage 4 - priority ordering, non-preemptive limitation & aging
java -cp target/classes com.taskengine.PrioritySchedulingDemo

# Stage 5 - monitoring dashboard, graceful shutdown & shutdownNow()
java -cp target/classes com.taskengine.MonitoringDashboardDemo

# Stage 6 - benchmark vs Java ExecutorService
java -cp target/classes com.taskengine.benchmark.ThreadPoolBenchmark
```

---

## Testing Instructions

Run the entire JUnit 5 test suite:
```bash
mvn test
```

Latest verified test results:

| Test Class | Tests | Status |
| :--- | ---: | :--- |
| `SharedStateSafetyTest` | 6 | Pass |
| `ThreadPoolTest` | 8 | Pass |
| `ThreadPoolConcurrencyTest` | 6 | Pass |
| `PriorityThreadPoolTest` | 8 | Pass |
| `Stage5And6Test` | 7 | Pass |
| **Total** | **35** | **0 failures, 0 errors, 0 skipped** |

Test coverage includes:
- Priority ordering (`HIGH > MEDIUM > LOW`) and FIFO ordering for equal priorities
- Overflow safety (`Long.MIN_VALUE` vs `Long.MAX_VALUE`, `promoteBy(Long.MAX_VALUE)`)
- Starvation prevention via priority aging
- Unique task IDs and timestamp monotonicity (`submittedAt <= startedAt <= finishedAt`)
- Atomic metrics consistency checked continuously by an observer thread under 5,000-task / 8-producer concurrent load
- Worker recovery from repeated `Exception` and `Error` failures
- Graceful `shutdown()` draining running + pending tasks and rejecting new submissions
- Immediate `shutdownNow()` cancelling pending tasks, interrupting running workers, and handling shutdown edge cases idempotently

---

## Sample Output

Output captured from `com.taskengine.MonitoringDashboardDemo`:

```text
=== Demo 1: Graceful shutdown with mixed priorities, failure, and dashboard ===
--- Live snapshot mid-execution ---
[priority-worker-1] db-query sleeping for 80 ms...
[priority-worker-2] email-batch sleeping for 60 ms...
+-----------------------------------------------------------------------+
| TASK EXECUTION ENGINE DASHBOARD   [12:55:25.690]   state=RUNNING       |
+-----------------------------------------------------------------------+
| Workers   : 2      | Submitted : 5        | Consistent : YES          |
| Pending   : 3      | Running   : 2        | Completed  : 0            |
| Failed    : 0      | Cancelled : 0        | Rejected   : 0            |
| Promoted  : 0      | Avg (ms)  : 0.000    | Min / Max  : 0.000 / 0.000
+-----------------------------------------------------------------------+
Rejected after shutdown: PriorityThreadPool is shut down, cannot accept 'late-arrival'
[priority-worker-2] risk-score result: sum(1..200000) = 20000100000
[priority-worker-2] cache-refresh sleeping for 40 ms...
--- Final dashboard after graceful shutdown ---
+-----------------------------------------------------------------------+
| TASK EXECUTION ENGINE DASHBOARD   [12:55:25.842]   state=TERMINATED    |
+-----------------------------------------------------------------------+
| Workers   : 2      | Submitted : 5        | Consistent : YES          |
| Pending   : 0      | Running   : 0        | Completed  : 4            |
| Failed    : 1      | Cancelled : 0        | Rejected   : 1            |
| Promoted  : 0      | Avg (ms)  : 53.235   | Min / Max  : 0.120 / 113.184
+-----------------------------------------------------------------------+
| ID   | Name               | Priority     | Status    | Start        | End          | Dur(ms) | Detail
+------+--------------------+--------------+-----------+--------------+--------------+---------+-------
| #2   | email-batch        | LOW          | COMPLETED | 12:55:25.681 | 12:55:25.780 |  98.031 |
| #3   | bad-payload        | HIGH         | FAILED    | 12:55:25.786 | 12:55:25.786 |   0.120 | IllegalStateException: Something went wrong inside bad-payload
| #4   | risk-score         | HIGH         | COMPLETED | 12:55:25.787 | 12:55:25.788 |   1.716 |
| #1   | db-query           | LOW          | COMPLETED | 12:55:25.681 | 12:55:25.795 | 113.184 |
| #5   | cache-refresh      | MEDIUM       | COMPLETED | 12:55:25.789 | 12:55:25.842 |  53.126 |
+-----------------------------------------------------------------------+

=== Demo 2: Immediate shutdownNow() while tasks are running and pending ===
Unstarted tasks returned by shutdownNow(): [queued-med-1, queued-low-1, queued-low-2]
+-----------------------------------------------------------------------+
| TASK EXECUTION ENGINE DASHBOARD   [12:55:25.851]   state=TERMINATED    |
+-----------------------------------------------------------------------+
| Workers   : 1      | Submitted : 4        | Consistent : YES          |
| Pending   : 0      | Running   : 0        | Completed  : 0            |
| Failed    : 1      | Cancelled : 3        | Rejected   : 0            |
| Promoted  : 0      | Avg (ms)  : 0.608    | Min / Max  : 0.608 / 0.608
+-----------------------------------------------------------------------+
| ID   | Name               | Priority     | Status    | Start        | End          | Dur(ms) | Detail
+------+--------------------+--------------+-----------+--------------+--------------+---------+-------
| #2   | queued-med-1       | MEDIUM       | CANCELLED | -            | 12:55:25.849 |   0.000 | Cancelled before execution
| #3   | queued-low-1       | LOW          | CANCELLED | -            | 12:55:25.849 |   0.000 | Cancelled before execution
| #4   | queued-low-2       | LOW          | CANCELLED | -            | 12:55:25.849 |   0.000 | Cancelled before execution
| #1   | long-running-job   | HIGH         | FAILED    | 12:55:25.849 | 12:55:25.849 |   0.608 | InterruptedException: sleep interrupted
+-----------------------------------------------------------------------+
```

---

## Graceful vs Immediate Shutdown & Interruption Handling

| Aspect | `shutdown()` (Graceful) | `shutdownNow()` (Immediate) |
| :--- | :--- | :--- |
| New submissions | Rejected (`IllegalStateException`, `rejected++`) | Rejected (`IllegalStateException`, `rejected++`) |
| Queued (pending) tasks | Drained and executed in priority + FIFO order | Drained, marked `CANCELLED`, returned to caller |
| Already-running tasks | Allowed to finish normally | Worker threads interrupted via `Thread.interrupt()` |
| Worker exit mechanism | Poison pills sorted behind all real tasks | Interrupt signal + `immediateShutdown` flag + poison pills |

**Interruption handling rules:**
- Interruption in Java is **cooperative**, not preemptive.
- If a worker is blocked in `queue.take()`, `InterruptedException` wakes it up, restores the interrupt flag (`Thread.currentThread().interrupt()`), and exits cleanly.
- If a worker is running a task that blocks on `Thread.sleep`, `wait`, or `join`, `InterruptedException` is caught, recorded as a failure with timestamp and duration, the interrupt flag is restored, and the worker exits the loop instead of swallowing the signal.
- **Limitation:** A running task performing uninterruptible CPU work or catching and ignoring `InterruptedException` will keep running until it finishes or explicitly checks `Thread.currentThread().isInterrupted()`.

---

## Benchmark Results

**Environment:** Java `21.0.12`, Windows 11 `amd64`, 22 logical CPUs, 2 warmup runs + 5 measured runs (logging disabled, `verbose = false`, GC hint before each run).

> Heap figures are approximate JVM-level deltas (`usedMemoryAfter - usedMemoryBefore`), not exact allocation profiler counts.

### Scenario A — Scheduling Overhead (50,000 no-op tasks, 4 threads)

| Implementation | Avg (ms) | Throughput (tasks/s) | Approx Heap Delta (MB) |
| :--- | ---: | ---: | ---: |
| Custom `ThreadPool` (FIFO) | 21.93 | 2,280,152 | 4.05 |
| Custom `PriorityThreadPool` | 65.99 | 757,692 | 15.90 |
| JDK `FixedThreadPool` | 15.10 | 3,310,171 | 3.42 |

### Scenario B — CPU-Bound (20,000 `sum(1..2000)` tasks, 4 threads)

| Implementation | Avg (ms) | Throughput (tasks/s) | Approx Heap Delta (MB) |
| :--- | ---: | ---: | ---: |
| Custom `ThreadPool` (FIFO) | 15.33 | 1,304,940 | 2.39 |
| Custom `PriorityThreadPool` | 32.83 | 609,147 | 4.13 |
| JDK `FixedThreadPool` | 13.26 | 1,508,202 | 1.37 |

### Scenario C — Simulated I/O-Bound (400 × 2 ms sleep tasks, 8 threads)

| Implementation | Avg (ms) | Throughput (tasks/s) | Approx Heap Delta (MB) |
| :--- | ---: | ---: | ---: |
| Custom `ThreadPool` (FIFO) | 145.91 | 2,741 | 0.32 |
| Custom `PriorityThreadPool` | 150.90 | 2,651 | 0.32 |
| JDK `FixedThreadPool` | 145.56 | 2,748 | 0.34 |

### Theoretical Expectations vs Measured Results

- **Expected:** `ExecutorService` (`ThreadPoolExecutor`) should outperform both custom pools on tiny tasks because it packs lifecycle state and worker count into a single lock-free `AtomicInteger ctl`, uses a minimal `Runnable` submission path, and has no per-task monitoring lock.
- **Measured:** Confirmed. On 50,000 no-op tasks, JDK `FixedThreadPool` was ~1.45× faster than custom FIFO `ThreadPool` and ~4.37× faster than `PriorityThreadPool`.
- **Why `PriorityThreadPool` is slower on micro-tasks:**
  1. `PriorityBlockingQueue` heap operations are `O(log n)` vs `O(1)` for `LinkedBlockingQueue`.
  2. Every task is wrapped in an immutable `ScheduledTask` object carrying metadata and `Instant` timestamps (hence the higher ~15.9 MB heap delta on 50,000 queued tasks).
  3. Every submission and completion acquires `lifecycleLock`, `PriorityTaskQueue.lock`, and `PoolMonitor` synchronized lock to guarantee atomic `submitted == pending + running + completed + failed + cancelled` snapshots.
- **Why I/O-bound workloads are nearly identical:** When tasks wait ~2 ms each, queue/monitoring overhead (microseconds) is negligible compared to I/O latency, so all three pools achieve ~2,650–2,750 tasks/s.

---

## Limitations and Future Improvements

### Current Limitations
- **Unbounded queues:** Both `LinkedBlockingQueue` and `PriorityBlockingQueue` are unbounded; under sustained overload where producers outpace workers, memory usage can grow without bound.
- **Non-preemptive priority scheduling:** A `HIGH` task cannot preempt a `LOW` task that is already executing; it only jumps ahead of queued tasks when a worker becomes free.
- **Aging scan cost:** `promoteStarvedTasks` scans queued items on `take()` when aging is enabled (`O(n)`), which trades throughput for strict starvation prevention under large backlogs.
- **No return values (`Future`):** Tasks are fire-and-forget (`void execute()`).
- **Cooperative cancellation:** `shutdownNow()` cannot forcibly stop uninterruptible loops or code that ignores `InterruptedException`.
- **Monitoring lock contention:** Single-lock `PoolMonitor` favors strict point-in-time consistency over maximum micro-benchmark throughput.

### Future Improvements
- Add **bounded queues** with configurable rejection policies (`Abort`, `CallerRuns`, `DiscardOldest`).
- Support **`Callable<V>` / `Future<V>`** results and task timeouts.
- Add **dynamic pool resizing** (core pool size, max pool size, keep-alive timeout).
- Replace the full-queue aging scan with a **time-indexed or per-priority bucket design** for `O(1)` aging checks.
- Add **scheduled / delayed task execution** (`schedule`, `scheduleAtFixedRate`).
- Export metrics in **Prometheus / OpenTelemetry** format or expose an HTTP status endpoint.
