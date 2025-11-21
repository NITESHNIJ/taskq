package benchmarks;

import com.taskq.core.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Backpressure saturation benchmark.
 *
 * <p>Enqueues 10,000 tasks into a queue with deliberately slow workers,
 * so the producer runs faster than consumers. Measures:
 * <ul>
 *   <li>Heap saturation depth (tasks waiting in the heap)
 *   <li>Zero-loss guarantee — all tasks either complete or remain in heap
 *   <li>Throughput under backpressure vs unconstrained baseline
 * </ul>
 *
 * <p>The Dispatcher's backpressure mechanism is tested here:
 * when the work queue is full, the dispatcher returns the task to the heap
 * on the same tick and retries on the next 100ms poll — no tasks are dropped
 * and the producer never blocks.
 *
 * <p>Expected output:
 * <pre>
 *   Enqueued: 10,000  Completed: 10,000  Lost: 0  ← PASS
 *   Max heap depth: ~8,000 (bounded by work queue capacity)
 *   Producer throughput: ~100,000 tasks/sec (heap push is O(log n))
 *   Consumer throughput: slower (bottlenecked by slow handlers)
 * </pre>
 */
public class BackpressureBenchmark {

    private static final int TOTAL_TASKS       = 10_000;
    private static final int WORKER_COUNT      = 4;
    private static final long HANDLER_SLEEP_MS = 5L;    // slow handler — producer outruns it

    public static void main(String[] args) throws Exception {
        System.out.println("=== Backpressure Saturation Benchmark ===");
        System.out.printf("Tasks: %,d  |  Workers: %d  |  Handler delay: %dms%n%n",
                TOTAL_TASKS, WORKER_COUNT, HANDLER_SLEEP_MS);

        AtomicInteger completed     = new AtomicInteger(0);
        AtomicLong    maxHeapDepth  = new AtomicLong(0);
        CountDownLatch done         = new CountDownLatch(TOTAL_TASKS);

        TaskQueue<Integer> queue = TaskQueue.<Integer>builder()
                .workerCount(WORKER_COUNT)
                .initialCapacity(TOTAL_TASKS + 64)
                .build();
        queue.start();

        // Producer thread — enqueues as fast as possible
        long enqueueStart = System.nanoTime();
        for (int i = 0; i < TOTAL_TASKS; i++) {
            final int taskNum = i;
            queue.enqueue(Task.<Integer>builder(Integer.class)
                    .priority(5)
                    .payload(taskNum)
                    .handler((ctx, num) -> {
                        Thread.sleep(HANDLER_SLEEP_MS);  // simulate slow work
                        completed.incrementAndGet();
                        done.countDown();
                    })
                    .build());

            // Sample heap depth every 100 tasks
            if (i % 100 == 0) {
                long depth = queue.stats().heapSize();
                maxHeapDepth.updateAndGet(prev -> Math.max(prev, depth));
            }
        }
        long enqueueNs = System.nanoTime() - enqueueStart;

        System.out.printf("Producer done: enqueued %,d tasks in %.2fs  (%.0f tasks/sec)%n",
                TOTAL_TASKS, enqueueNs / 1e9, TOTAL_TASKS / (enqueueNs / 1e9));
        System.out.printf("Max heap depth observed during enqueue: %,d%n", maxHeapDepth.get());
        System.out.println("Waiting for workers to drain...");

        boolean drained = done.await(120, TimeUnit.SECONDS);
        queue.close(5_000);

        System.out.println();
        System.out.printf("Completed: %,d / %,d%n", completed.get(), TOTAL_TASKS);
        int lost = TOTAL_TASKS - completed.get();
        System.out.printf("Lost: %d%n", lost);

        if (lost == 0 && drained) {
            System.out.println("PASS: zero-loss guaranteed under backpressure.");
        } else if (lost > 0) {
            System.out.printf("FAIL: %d tasks were lost — check dispatcher backpressure logic.%n", lost);
        } else {
            System.out.println("WARN: drain timed out — increase timeout or reduce HANDLER_SLEEP_MS.");
        }
    }
}
