package com.taskq.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that tasks replayed from the DLQ are re-enqueued with a reset
 * attempt counter, re-executed by the handler, and removed from the DLQ
 * on success.
 */
@Timeout(20)
class DLQReplayTest {

    @Test
    void replayDLQ_successfulHandler_removesFromDLQ() throws InterruptedException {
        AtomicInteger failCount    = new AtomicInteger(0);
        AtomicInteger successCount = new AtomicInteger(0);
        CountDownLatch successLatch = new CountDownLatch(1);

        RetryPolicy noRetry = RetryPolicy.NO_RETRY;

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        // Fail once → land in DLQ
        queue.enqueue(Task.<String>builder(String.class)
                .id("replay-me")
                .payload("test-payload")
                .retryPolicy(noRetry)
                .handler((ctx, p) -> {
                    failCount.incrementAndGet();
                    throw new RuntimeException("initial failure");
                })
                .build());

        // wait for DLQ entry
        long deadline = System.currentTimeMillis() + 5_000;
        while (queue.deadLetterQueue().isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertEquals(1, queue.deadLetterQueue().size(), "Task should be in DLQ");
        assertEquals(1, failCount.get());

        // Replay with a succeeding handler
        boolean replayed = queue.replayDLQ("replay-me", (ctx, p) -> {
            successCount.incrementAndGet();
            successLatch.countDown();
        });

        assertTrue(replayed, "replayDLQ() should return true for known taskId");

        assertTrue(successLatch.await(5, TimeUnit.SECONDS),
                "Replayed task should execute successfully");

        assertEquals(1, successCount.get());
        assertEquals(0, queue.deadLetterQueue().size(),
                "DLQ should be empty after successful replay");

        queue.close(3_000);
    }

    @Test
    void replayAllDLQ_reEnqueuesAllEntries() throws InterruptedException {
        int dlqSize = 5;
        CountDownLatch successLatch = new CountDownLatch(dlqSize);
        AtomicInteger successCount  = new AtomicInteger(0);

        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(2)
                .build();
        queue.start();

        // Fill DLQ with 5 non-retryable failures
        for (int i = 0; i < dlqSize; i++) {
            String id = "dlq-task-" + i;
            queue.enqueue(Task.<String>builder(String.class)
                    .id(id)
                    .payload("payload-" + i)
                    .retryPolicy(RetryPolicy.NO_RETRY)
                    .handler((ctx, p) -> {
                        throw new NonRetryableException("always fails");
                    })
                    .build());
        }

        // wait for all to land in DLQ
        long deadline = System.currentTimeMillis() + 8_000;
        while (queue.deadLetterQueue().size() < dlqSize && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
        assertEquals(dlqSize, queue.deadLetterQueue().size(), "All tasks should be in DLQ");

        // Replay all
        int replayed = queue.replayAllDLQ((ctx, p) -> {
            successCount.incrementAndGet();
            successLatch.countDown();
        });

        assertEquals(dlqSize, replayed, "replayAllDLQ() should return count of replayed tasks");
        assertTrue(successLatch.await(10, TimeUnit.SECONDS),
                "All replayed tasks should succeed; done=" + successCount.get());
        assertEquals(dlqSize, successCount.get());
        assertEquals(0, queue.deadLetterQueue().size(), "DLQ should be empty after replay-all");

        queue.close(3_000);
    }

    @Test
    void replayDLQ_unknownId_returnsFalse() {
        TaskQueue<String> queue = TaskQueue.<String>builder().workerCount(1).build();
        queue.start();
        assertFalse(queue.replayDLQ("does-not-exist", (ctx, p) -> {}));
        queue.close(1_000);
    }
}
