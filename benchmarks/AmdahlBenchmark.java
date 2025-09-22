package benchmarks;

import com.taskq.core.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Amdahl's Law throughput benchmark.
 *
 * Measures tasks/sec at worker counts: 1, 2, 4, 8, 16, 32.
 * Each task simulates a fixed amount of work (CPU spin for WORK_MICROS)
 * to make the serial fraction (heap lock) meaningful.
 *
 * Run with: mvn test -Dtest=AmdahlBenchmark
 *
 * Expected output:
 *   workers=1  : xxxx tasks/sec  speedup=1.00x
 *   workers=2  : xxxx tasks/sec  speedup=X.xx x
 *   ...
 *   workers=32 : xxxx tasks/sec  speedup=X.xx x
 */
public class AmdahlBenchmark {

    private static final int TASK_COUNT    = 10_000;
    private static final long WORK_MICROS  = 100; // simulate 100µs of work per task
    private static final int[] WORKER_COUNTS = {1, 2, 4, 8, 16, 32};

    public static void main(String[] args) throws Exception {
        System.out.println("=== Amdahl's Law Benchmark — taskq ===");
        System.out.printf("Tasks: %,d  |  Work per task: %dµs%n%n",
                TASK_COUNT, WORK_MICROS);

        double baselineTps = 0;

        for (int workers : WORKER_COUNTS) {
            double tps = runBenchmark(workers);
            if (baselineTps == 0) baselineTps = tps;
            double speedup = tps / baselineTps;
            System.out.printf("workers=%-3d : %8.0f tasks/sec   speedup=%.2fx%n",
                    workers, tps, speedup);
        }

        System.out.println("\nTheoretical max (S=0.01): ~100x");
        System.out.println("Heap lock contention is the serial fraction S.");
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

        double seconds = elapsed / 1e9;
        return TASK_COUNT / seconds;
    }

    private static void spinMicros(long micros) {
        long end = System.nanoTime() + micros * 1_000L;
        //noinspection StatementWithEmptyBody
        while (System.nanoTime() < end) { /* spin */ }
    }
}
