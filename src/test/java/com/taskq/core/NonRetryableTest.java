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
 * Verifies that a {@link NonRetryableException} bypasses backoff entirely
 * and routes the task to the DLQ on the very first failure.
 */
@Timeout(15)
class NonRetryableTest {

    @Test
    void nonRetryableException_immediatelyInDLQ_noRetries() throws InterruptedException {
        AtomicInteger callCount = new AtomicInteger(0);

        RetryPolicy policyWithManyRetries = RetryPolicy.builder()
                .maxAttempts(10)
                .baseDelay(Duration.ofSeconds(1)) // would make test take 10s if retried
                .build();

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        queue.enqueue(Task.<String>builder(String.class)
                .payload("permanent-fail")
                .retryPolicy(policyWithManyRetries)
                .handler((ctx, p) -> {
                    callCount.incrementAndGet();
                    throw new NonRetryableException("data validation failed — payload malformed");
                })
                .build());

        // DLQ should populate almost immediately (no backoff)
        long deadline = System.currentTimeMillis() + 5_000;
        List<DeadLetterQueue.Entry<String>> dlqEntries = List.of();
        while (System.currentTimeMillis() < deadline) {
            dlqEntries = queue.deadLetterQueue().list();
            if (!dlqEntries.isEmpty()) break;
            Thread.sleep(50);
        }

        assertEquals(1, callCount.get(),
                "Handler must be called exactly once — no retries for NonRetryableException");
        assertEquals(1, dlqEntries.size(),
                "Exactly one DLQ entry expected");

        DeadLetterQueue.Entry<String> entry = dlqEntries.get(0);
        assertEquals("permanent-fail", entry.payload());
        assertTrue(entry.failureReason().contains("data validation failed"),
                "DLQ reason should contain original message: " + entry.failureReason());

        queue.close(2_000);
    }

    @Test
    void nonRetryableErrors_wrap_isPermanent_detection() {
        RuntimeException root = new RuntimeException("some wrapper",
                new NonRetryableException("inner permanent"));

        assertTrue(NonRetryableErrors.isPermanent(root),
                "isPermanent should find NonRetryableException in cause chain");

        NonRetryableException unwrapped = NonRetryableErrors.unwrap(root);
        assertNotNull(unwrapped);
        assertEquals("inner permanent", unwrapped.getMessage());
    }

    @Test
    void wrappedNonRetryable_throughWorkerPool_alsoDLQ() throws InterruptedException {
        AtomicInteger callCount = new AtomicInteger(0);

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        queue.enqueue(Task.<String>builder(String.class)
                .payload("wrapped-fail")
                .retryPolicy(RetryPolicy.builder().maxAttempts(5).build())
                .handler((ctx, p) -> {
                    callCount.incrementAndGet();
                    // simulate a library wrapping our exception
                    throw new RuntimeException("wrapper",
                            NonRetryableErrors.wrap("database constraint violated", null));
                })
                .build());

        long deadline = System.currentTimeMillis() + 5_000;
        while (queue.deadLetterQueue().isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }

        assertEquals(1, callCount.get(), "Wrapped NonRetryable should not be retried");
        assertEquals(1, queue.deadLetterQueue().size());

        queue.close(2_000);
    }
}
