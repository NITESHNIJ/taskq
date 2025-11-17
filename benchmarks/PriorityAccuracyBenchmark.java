package benchmarks;

import com.taskq.core.*;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Priority scheduling accuracy benchmark.
 *
 * <p>Enqueues a batch of tasks across 3 priority bands (high/medium/low),
 * then verifies that high-priority tasks execute first by recording the
 * execution order and measuring what fraction of the top-N completions
 * were high-priority tasks.
 *
 * <p>Uses a single worker to eliminate non-determinism from concurrent
 * scheduling — with N workers, a low-priority task dispatched just before
 * a high-priority one may execute slightly earlier due to CPU scheduling.
 *
 * <pre>
 *   Setup:
 *     300 tasks — 100 high (priority=9), 100 medium (priority=5), 100 low (priority=1)
 *     All enqueued before queue starts to guarantee heap ordering is respected.
 *
 *   Expected:
 *     First 100 completions → 100% high-priority
 *     Next  100 completions → 100% medium-priority
 *     Last  100 completions → 100% low-priority
 * </pre>
 *
 * Run:
 * <pre>
 *   java -cp target/classes:... benchmarks.PriorityAccuracyBenchmark
 * </pre>
 */
public class PriorityAccuracyBenchmark {

    private static final int PER_BAND = 100;
    private static final int TOTAL    = PER_BAND * 3;

    private static final int PRIORITY_HIGH   = 9;
    private static final int PRIORITY_MEDIUM = 5;
    private static final int PRIORITY_LOW    = 1;

    record ExecutionRecord(int priority, long completedAtNanos) {}

    public static void main(String[] args) throws Exception {
        System.out.println("=== Priority Scheduling Accuracy Benchmark ===");
        System.out.printf("Tasks: %d (%d high / %d medium / %d low)  |  Workers: 1%n%n",
                TOTAL, PER_BAND, PER_BAND, PER_BAND);

        List<ExecutionRecord> records = new CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(TOTAL);

        // Build the queue but DO NOT start it yet — we want to pre-populate the heap.
        TaskQueue<Integer> queue = TaskQueue.<Integer>builder()
                .workerCount(1)          // single worker: pure priority ordering
                .initialCapacity(TOTAL + 16)
                .build();

        // Enqueue in randomised order so the heap must reorder them correctly.
        List<Integer> priorities = new ArrayList<>();
        for (int i = 0; i < PER_BAND; i++) {
            priorities.add(PRIORITY_HIGH);
            priorities.add(PRIORITY_MEDIUM);
            priorities.add(PRIORITY_LOW);
        }
        Collections.shuffle(priorities);

        // Stage tasks — queue not yet started, so they sit in the heap unsorted.
        for (int p : priorities) {
            queue.enqueue(Task.<Integer>builder(Integer.class)
                    .priority(p)
                    .payload(p)
                    .handler((ctx, priority) -> {
                        records.add(new ExecutionRecord(priority, System.nanoTime()));
                        done.countDown();
                    })
                    .build());
        }

        // Start the queue — dispatcher begins draining the heap in priority order.
        queue.start();
        done.await(30, TimeUnit.SECONDS);
        queue.close(2_000);

        // -----------------------------------------------------------------------
        // Analysis

        List<ExecutionRecord> ordered = new ArrayList<>(records);
        ordered.sort((a, b) -> Long.compare(a.completedAtNanos(), b.completedAtNanos()));

        AtomicInteger highFirst  = countBand(ordered, 0,          PER_BAND, PRIORITY_HIGH);
        AtomicInteger medSecond  = countBand(ordered, PER_BAND,   PER_BAND * 2, PRIORITY_MEDIUM);
        AtomicInteger lowThird   = countBand(ordered, PER_BAND * 2, TOTAL,     PRIORITY_LOW);

        double highAcc = 100.0 * highFirst.get() / PER_BAND;
        double medAcc  = 100.0 * medSecond.get() / PER_BAND;
        double lowAcc  = 100.0 * lowThird.get()  / PER_BAND;

        System.out.printf("%-20s %-15s %-12s%n", "Band", "Count in slot", "Accuracy");
        System.out.println("─".repeat(50));
        System.out.printf("%-20s %-15d %.1f%%%n", "High  (slots 1-100)",   highFirst.get(), highAcc);
        System.out.printf("%-20s %-15d %.1f%%%n", "Medium (slots 101-200)", medSecond.get(), medAcc);
        System.out.printf("%-20s %-15d %.1f%%%n", "Low   (slots 201-300)", lowThird.get(),  lowAcc);

        System.out.println();
        double overall = (highFirst.get() + medSecond.get() + lowThird.get()) * 100.0 / TOTAL;
        System.out.printf("Overall scheduling accuracy: %.1f%%%n", overall);

        if (overall < 99.0) {
            System.out.println("WARN: accuracy below 99% — check dispatcher tick alignment.");
        } else {
            System.out.println("PASS: priority ordering maintained correctly.");
        }
    }

    private static AtomicInteger countBand(List<ExecutionRecord> ordered,
                                            int from, int to, int expectedPriority) {
        AtomicInteger count = new AtomicInteger();
        for (int i = from; i < to && i < ordered.size(); i++) {
            if (ordered.get(i).priority() == expectedPriority) count.incrementAndGet();
        }
        return count;
    }
}
