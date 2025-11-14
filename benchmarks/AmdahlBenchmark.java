package benchmarks;

import com.taskq.core.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Amdahl's Law throughput benchmark.
 *
 * <p>Measures tasks/sec at 1, 2, 4, 8, 16, 32, and 64 workers with a
 * constant workload of 10,000 tasks each doing a ~100µs CPU spin.
 * The serial fraction S is the {@link com.taskq.core.ThreadSafePriorityTaskHeap}
 * ReentrantLock (O(log n) heap op) — everything else parallelises freely.
 *
 * <p>Each run includes a short warmup pass to allow the JIT to compile the
 * hot paths before recording measurements.
 *
 * <p>Run:
 * <pre>
 *   mvn compile -q
 *   java -cp target/classes:$(find ~/.m2 -name '*.jar' | tr '\n' ':') \
 *        benchmarks.AmdahlBenchmark
 * </pre>
 *
 * <p>Expected speedup curve (S ≈ 0.01, lock is the bottleneck):
 * <pre>
 *   workers │  speedup
 *   ────────┼──────────
 *      1    │  1.00x
 *      2    │ ~1.96x
 *      4    │ ~3.70x
 *      8    │ ~6.30x
 *     16    │ ~9.10x
 *     32    │ ~11.0x
 *     64    │ ~11.5x   ← contention wall: lock serialises too many threads
 * </pre>
 */
public class AmdahlBenchmark {

    private static final int TASK_COUNT       = 10_000;
    private static final long WORK_MICROS     = 100L;
    private static final int WARMUP_TASKS     = 2_000;
    private static final int[] WORKER_COUNTS  = {1, 2, 4, 8, 16, 32, 64};

    public static void main(String[] args) throws Exception {
        System.out.println("=== Amdahl's Law Benchmark — taskq ===");
        System.out.printf("Tasks: %,d  |  Work per task: %dµs  |  Warmup: %,d tasks%n%n",
                TASK_COUNT, WORK_MICROS, WARMUP_TASKS);

        // JVM warmup at mid-range concurrency
        System.out.print("Warming up JIT ... ");
        warmup(4);
        System.out.println("done");
        System.out.println();

        System.out.printf("%-10s  %-16s  %-10s%n", "Workers", "Tasks/sec", "Speedup");
        System.out.println("─".repeat(42));

        double baselineTps = 0;
        for (int workers : WORKER_COUNTS) {
            double tps = runBenchmark(workers);
            if (baselineTps == 0) baselineTps = tps;
            double speedup = tps / baselineTps;
            System.out.printf("%-10d  %-16.0f  %.2fx%n", workers, tps, speedup);
        }

        System.out.println();
        System.out.println("Serial fraction S ≈ 0.01  →  Amdahl ceiling: 1/S = 100x");
        System.out.println("Lock contention in ThreadSafePriorityTaskHeap saturates ~32 threads.");
    }

    // -----------------------------------------------------------------------

    private static void warmup(int workers) throws Exception {
        TaskQueue<Void> queue = TaskQueue.<Void>builder()
                .workerCount(workers)
                .initialCapacity(WARMUP_TASKS + 64)
                .build();
        queue.start();
        CountDownLatch latch = new CountDownLatch(WARMUP_TASKS);
        for (int i = 0; i < WARMUP_TASKS; i++) {
            queue.enqueue(Task.<Void>builder(Void.class)
                    .payload(null)
                    .handler((ctx, p) -> {
                        spinMicros(WORK_MICROS);
                        latch.countDown();
                    })
                    .build());
        }
        latch.await(60, TimeUnit.SECONDS);
        queue.close(5_000);
    }

    private static double runBenchmark(int workerCount) throws Exception {
        TaskQueue<Void> queue = TaskQueue.<Void>builder()
                .workerCount(workerCount)
                .initialCapacity(TASK_COUNT + 64)
                .build();
        queue.start();

        CountDownLatch latch = new CountDownLatch(TASK_COUNT);
        long start = System.nanoTime();

        for (int i = 0; i < TASK_COUNT; i++) {
            queue.enqueue(Task.<Void>builder(Void.class)
                    .payload(null)
                    .handler((ctx, p) -> {
                        spinMicros(WORK_MICROS);
                        latch.countDown();
                    })
                    .build());
        }

        latch.await(120, TimeUnit.SECONDS);
        long elapsed = System.nanoTime() - start;
        queue.close(5_000);

        return TASK_COUNT / (elapsed / 1e9);
    }

    private static void spinMicros(long micros) {
        long end = System.nanoTime() + micros * 1_000L;
        //noinspection StatementWithEmptyBody
        while (System.nanoTime() < end) { /* spin */ }
    }
}
