package com.taskq.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that a handler that always fails is retried exactly maxAttempts
 * times and then its task lands in the DLQ with the correct failure reason.
 */
@Timeout(30)
class RetryExhaustionTest {

    @Test
    void alwaysFailingTask_exhaustsRetries_landInDLQ() throws InterruptedException {
        int maxAttempts = 3;
        AtomicInteger callCount = new AtomicInteger(0);
        CountDownLatch dlqLatch  = new CountDownLatch(1);

        RetryPolicy fastPolicy = RetryPolicy.builder()
                .maxAttempts(maxAttempts)
                .baseDelay(Duration.ofMillis(50))  // fast for tests
                .maxDelay(Duration.ofMillis(200))
                .multiplier(2.0)
                .jitterFraction(0.0)               // no jitter for determinism
                .build();

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        queue.enqueue(Task.<String>builder(String.class)
                .payload("will-fail")
                .retryPolicy(fastPolicy)
                .handler((ctx, p) -> {
                    callCount.incrementAndGet();
                    throw new RuntimeException("simulated failure attempt " + callCount.get());
                })
                .build());

        // Poll DLQ until entry appears (max 10s)
        long deadline = System.currentTimeMillis() + 10_000;
        List<DeadLetterQueue.Entry<String>> dlqEntries = List.of();
        while (System.currentTimeMillis() < deadline) {
            dlqEntries = queue.deadLetterQueue().list();
            if (!dlqEntries.isEmpty()) {
                dlqLatch.countDown();
                break;
            }
            Thread.sleep(100);
        }

        assertTrue(dlqLatch.await(0, TimeUnit.MILLISECONDS),
                "Task never landed in DLQ within 10s");

        assertEquals(maxAttempts, callCount.get(),
                "Handler should be called exactly maxAttempts=" + maxAttempts + " times");

        assertEquals(1, dlqEntries.size());
        DeadLetterQueue.Entry<String> entry = dlqEntries.get(0);
        assertEquals("will-fail", entry.payload());
        assertEquals(maxAttempts, entry.attemptsMade());
        assertNotNull(entry.failureReason());
        assertTrue(entry.failureReason().contains("simulated failure"),
                "Unexpected failure reason: " + entry.failureReason());

        queue.close(3_000);
    }

    @Test
    void backoffDelayIsRespected() throws InterruptedException {
        AtomicInteger callCount = new AtomicInteger(0);
        long[] callTimestamps   = new long[3];

        RetryPolicy policy = RetryPolicy.builder()
                .maxAttempts(3)
                .baseDelay(Duration.ofMillis(100))
                .maxDelay(Duration.ofMillis(500))
                .multiplier(2.0)
                .jitterFraction(0.0)
                .build();

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        queue.enqueue(Task.<String>builder(String.class)
                .payload("backoff-test")
                .retryPolicy(policy)
                .handler((ctx, p) -> {
                    int idx = callCount.getAndIncrement();
                    if (idx < callTimestamps.length) callTimestamps[idx] = System.currentTimeMillis();
                    throw new RuntimeException("fail");
                })
                .build());

        // wait for all 3 attempts
        long deadline = System.currentTimeMillis() + 10_000;
        while (callCount.get() < 3 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }

        assertEquals(3, callCount.get(), "Expected exactly 3 attempts");

        // gap between attempt 1→2 should be >= 100ms (baseDelay)
        long gap1 = callTimestamps[1] - callTimestamps[0];
        assertTrue(gap1 >= 80, "Gap between attempt 1 and 2 too short: " + gap1 + "ms");

        // gap between attempt 2→3 should be >= 200ms (baseDelay * multiplier^1)
        long gap2 = callTimestamps[2] - callTimestamps[1];
        assertTrue(gap2 >= 160, "Gap between attempt 2 and 3 too short: " + gap2 + "ms");

        queue.close(3_000);
    }
}
