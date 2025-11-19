package benchmarks;

import com.taskq.core.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Retry thundering-herd benchmark.
 *
 * <p>Simulates a scenario where N tasks all fail simultaneously (like a
 * backend outage). Without jitter, all tasks retry at exactly the same
 * scheduled time — the spike hits the backend again at once. With jitter,
 * retries are spread across a time window, smoothing the load.
 *
 * <p>This benchmark measures the max number of concurrent retry-attempts
 * in any 100ms window, comparing jitter vs no-jitter retry policies.
 *
 * <p>Expected result:
 * <pre>
 *   No-jitter:   concurrentPeak = N  (all retry simultaneously)
 *   With-jitter: concurrentPeak ≈ N × jitterFraction  (spread over window)
 * </pre>
 *
 * <p>Run:
 * <pre>
 *   java -cp target/classes:... benchmarks.RetryThunderingHerdBenchmark
 * </pre>
 */
public class RetryThunderingHerdBenchmark {

    private static final int    CONCURRENT_TASKS  = 50;
    private static final long   WINDOW_MS         = 100L;   // measurement bucket size
    private static final int    FAIL_ATTEMPTS     = 1;      // fail once, then succeed

    public static void main(String[] args) throws Exception {
        System.out.println("=== Retry Thundering-Herd Benchmark ===");
        System.out.printf("Tasks: %d  |  Each fails %d time(s) then succeeds%n%n",
                CONCURRENT_TASKS, FAIL_ATTEMPTS);

        long noJitterPeak = runScenario("No-jitter", RetryPolicy.builder()
                .maxAttempts(3)
                .baseDelay(Duration.ofMillis(500))
                .maxDelay(Duration.ofSeconds(5))
                .multiplier(1.0)     // constant delay — no exponential growth
                .jitterFraction(0.0) // zero jitter → thundering herd
                .build());

        long jitterPeak = runScenario("With-jitter", RetryPolicy.builder()
                .maxAttempts(3)
                .baseDelay(Duration.ofMillis(500))
                .maxDelay(Duration.ofSeconds(5))
                .multiplier(1.0)
                .jitterFraction(0.5) // 50% jitter → 250ms spread window
                .build());

        System.out.println();
        System.out.println("─".repeat(50));
        System.out.printf("No-jitter peak concurrent retries:   %d%n", noJitterPeak);
        System.out.printf("With-jitter peak concurrent retries: %d%n", jitterPeak);
        double reduction = 100.0 * (noJitterPeak - jitterPeak) / Math.max(noJitterPeak, 1);
        System.out.printf("Peak reduction from jitter: %.1f%%%n", reduction);

        if (jitterPeak < noJitterPeak) {
            System.out.println("PASS: jitter successfully spread retry spikes.");
        } else {
            System.out.println("INFO: jitter had minimal effect at this concurrency level.");
        }
    }

    private static long runScenario(String label, RetryPolicy policy) throws Exception {
        AtomicInteger  successCount     = new AtomicInteger(0);
        CountDownLatch done             = new CountDownLatch(CONCURRENT_TASKS);
        List<Long>     attemptTimestamps = new ArrayList<>();
        Object         lock             = new Object();

        TaskQueue<Void> queue = TaskQueue.<Void>builder()
                .workerCount(CONCURRENT_TASKS)
                .initialCapacity(CONCURRENT_TASKS + 16)
                .build();
        queue.start();

        AtomicLong failCount = new AtomicLong(0);

        for (int i = 0; i < CONCURRENT_TASKS; i++) {
            queue.enqueue(Task.<Void>builder(Void.class)
                    .priority(5)
                    .payload(null)
                    .retryPolicy(policy)
                    .handler((ctx, p) -> {
                        synchronized (lock) {
                            attemptTimestamps.add(System.currentTimeMillis());
                        }
                        if (failCount.getAndIncrement() < CONCURRENT_TASKS) {
                            // First wave of executions — all fail to simulate outage
                            throw new RuntimeException("Simulated outage");
                        }
                        successCount.incrementAndGet();
                        done.countDown();
                    })
                    .build());
        }

        done.await(30, TimeUnit.SECONDS);
        queue.close(2_000);

        // Find peak concurrent retries in any WINDOW_MS bucket
        long peak = 0;
        synchronized (lock) {
            List<Long> sorted = new ArrayList<>(attemptTimestamps);
            sorted.sort(Long::compare);
            // sliding window: how many timestamps fall within [t, t+WINDOW_MS)?
            int left = 0;
            for (int right = 0; right < sorted.size(); right++) {
                while (sorted.get(right) - sorted.get(left) > WINDOW_MS) left++;
                peak = Math.max(peak, right - left + 1);
            }
        }

        System.out.printf("[%-12s] attempts=%d  peak-in-%dms-window=%d%n",
                label, attemptTimestamps.size(), WINDOW_MS, peak);
        return peak;
    }
}
