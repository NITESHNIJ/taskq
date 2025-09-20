package com.taskq.core;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that close() waits for in-flight tasks up to the drain timeout
 * and does not drop tasks that are already executing.
 */
@Timeout(30)
class GracefulShutdownTest {

    @Test
    void inFlightTasksComplete_beforeDrainTimeoutExpires() throws InterruptedException {
        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(4)
                .build();
        queue.start();

        int taskCount = 20;
        CountDownLatch started   = new CountDownLatch(taskCount);
        CountDownLatch completed = new CountDownLatch(taskCount);
        AtomicInteger finishedCount = new AtomicInteger(0);

        for (int i = 0; i < taskCount; i++) {
            queue.enqueue(Task.<String>builder(String.class)
                    .payload("slow-" + i)
                    .handler((ctx, p) -> {
                        started.countDown();
                        Thread.sleep(200); // simulate 200ms work
                        finishedCount.incrementAndGet();
                        completed.countDown();
                    })
                    .build());
        }

        // Wait until at least some tasks have started before triggering close
        assertTrue(started.await(5, TimeUnit.SECONDS), "Tasks did not start in time");

        long closeStart = System.currentTimeMillis();
        queue.close(10_000); // 10s drain — tasks only need ~200ms each
        long elapsed = System.currentTimeMillis() - closeStart;

        // All 20 tasks should have completed before close() returned
        assertEquals(taskCount, finishedCount.get(),
                "Expected all " + taskCount + " tasks to complete; got " + finishedCount.get());

        // Close should have returned well before the 10s drain timeout
        assertTrue(elapsed < 8_000,
                "close() took " + elapsed + "ms — suspiciously close to drain timeout");
    }

    @Test
    void closeDrainTimeout_doesNotHangForever() throws InterruptedException {
        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(2)
                .build();
        queue.start();

        CountDownLatch blocked = new CountDownLatch(1);

        // Enqueue tasks that block indefinitely (until interrupted)
        for (int i = 0; i < 2; i++) {
            queue.enqueue(Task.<String>builder(String.class)
                    .payload("hang-" + i)
                    .handler((ctx, p) -> {
                        blocked.await(); // waits forever unless interrupted
                    })
                    .build());
        }

        // Wait briefly for tasks to start executing
        Thread.sleep(300);

        long start = System.currentTimeMillis();
        queue.close(500); // 500ms drain timeout — should NOT hang
        long elapsed = System.currentTimeMillis() - start;

        // close() must return within a reasonable margin of the drain timeout
        assertTrue(elapsed < 3_000,
                "close() did not return within 3s despite 500ms drain timeout; elapsed=" + elapsed + "ms");

        blocked.countDown(); // unblock handler threads so JVM can exit cleanly
    }

    @Test
    void enqueueDuringClose_throwsQueueClosedException() throws InterruptedException {
        TaskQueue<String> queue = TaskQueue.<String>builder()
                .workerCount(1)
                .build();
        queue.start();

        CountDownLatch hold = new CountDownLatch(1);
        queue.enqueue(Task.<String>builder(String.class)
                .payload("holding")
                .handler((ctx, p) -> hold.await())
                .build());

        Thread.sleep(100); // let task start

        Thread closer = new Thread(() -> queue.close(5_000));
        closer.start();
        Thread.sleep(100); // let close() set the flag

        assertThrows(QueueClosedException.class, () ->
                queue.enqueue(Task.<String>builder(String.class)
                        .payload("rejected")
                        .handler((ctx, p) -> {})
                        .build()));

        hold.countDown();
        closer.join(5_000);
    }
}
