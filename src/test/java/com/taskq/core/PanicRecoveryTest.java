package com.taskq.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that a handler throwing an Error or unexpected RuntimeException
 * does not kill the worker thread — the pool stays alive and keeps processing.
 */
@Timeout(20)
class PanicRecoveryTest {

    @Test
    void workerSurvivesPanic_subsequentTasksExecute() throws InterruptedException {
        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(2)
                .build();
        queue.start();

        AtomicInteger goodTasksDone = new AtomicInteger(0);
        CountDownLatch allDone = new CountDownLatch(5);

        // Inject a panicking task first
        queue.enqueue(Task.<String>builder(String.class)
                .payload("panic")
                .retryPolicy(RetryPolicy.NO_RETRY) // goes to DLQ immediately
                .handler((ctx, p) -> {
                    throw new RuntimeException("simulated panic");
                })
                .build());

        // Then enqueue 5 good tasks — workers must still handle them
        for (int i = 0; i < 5; i++) {
            queue.enqueue(Task.<String>builder(String.class)
                    .payload("good-" + i)
                    .handler((ctx, p) -> {
                        goodTasksDone.incrementAndGet();
                        allDone.countDown();
                    })
                    .build());
        }

        assertTrue(allDone.await(10, TimeUnit.SECONDS),
                "Worker pool did not survive panic; goodTasksDone=" + goodTasksDone.get());
        assertEquals(5, goodTasksDone.get());

        queue.close(3_000);
    }

    @Test
    void nonRetryableException_routedToDlq_workerContinues() throws InterruptedException {
        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        CountDownLatch done = new CountDownLatch(1);

        queue.enqueue(Task.<String>builder(String.class)
                .payload("bad")
                .handler((ctx, p) -> {
                    throw new NonRetryableException("permanent failure");
                })
                .build());

        queue.enqueue(Task.<String>builder(String.class)
                .payload("good")
                .handler((ctx, p) -> done.countDown())
                .build());

        assertTrue(done.await(8, TimeUnit.SECONDS),
                "Worker did not continue after NonRetryableException");
        assertEquals(1, queue.deadLetterQueue().size());

        queue.close(2_000);
    }
}
