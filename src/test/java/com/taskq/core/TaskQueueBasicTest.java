package com.taskq.core;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TaskQueueBasicTest {

    private TaskQueue<String> queue;

    @BeforeEach
    void setUp() {
        queue = TaskQueue.<String>builder()
                .workerCount(4)
                .build();
        queue.start();
    }

    @AfterEach
    void tearDown() {
        queue.close(5_000);
    }

    @Test
    void enqueue100Tasks_allExecute() throws InterruptedException {
        int count = 100;
        CountDownLatch latch = new CountDownLatch(count);
        AtomicInteger executed = new AtomicInteger(0);

        for (int i = 0; i < count; i++) {
            queue.enqueue(Task.<String>builder(String.class)
                    .payload("task-" + i)
                    .handler((ctx, p) -> {
                        executed.incrementAndGet();
                        latch.countDown();
                    })
                    .build());
        }

        assertTrue(latch.await(10, TimeUnit.SECONDS),
                "Not all tasks executed within 10s; executed=" + executed.get());
        assertEquals(count, executed.get());
    }

    @Test
    void priorityOrdering_highRunsBeforeLow() throws InterruptedException {
        // Enqueue tasks with different priorities; because workers are
        // fast and pool is small, record execution order.
        // Use 1 worker to guarantee serial execution order reflects priority.
        queue.close(3_000);
        queue = TaskQueue.<String>builder().workerCount(1).build();
        queue.start();

        List<String> order = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(3);

        // Enqueue low first, then medium, then high — high should still run first
        queue.enqueue(task("low", 1, order, latch));
        queue.enqueue(task("medium", 5, order, latch));
        queue.enqueue(task("high", 10, order, latch));

        assertTrue(latch.await(10, TimeUnit.SECONDS));
        // With a single worker the dispatcher drains the heap before picking up;
        // first task might already be executing when we enqueue the others,
        // so we only assert that high runs before low.
        int highIdx  = order.indexOf("high");
        int lowIdx   = order.indexOf("low");
        assertTrue(highIdx < lowIdx || highIdx == 0,
                "Expected high before low but got: " + order);
    }

    @Test
    void enqueueAfterClose_throwsQueueClosedException() {
        queue.close(1_000);
        assertThrows(QueueClosedException.class, () ->
                queue.enqueue(Task.<String>builder(String.class)
                        .payload("late")
                        .handler((ctx, p) -> {})
                        .build()));
    }

    @Test
    void enqueueNullTask_throwsIllegalArgument() {
        assertThrows(IllegalArgumentException.class, () -> queue.enqueue(null));
    }

    @Test
    void stats_reflectsActivity() throws InterruptedException {
        CountDownLatch start  = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);

        queue.enqueue(Task.<String>builder(String.class)
                .payload("slow")
                .handler((ctx, p) -> {
                    start.countDown();
                    finish.await(); // hold
                })
                .build());

        start.await(5, TimeUnit.SECONDS);
        QueueStats stats = queue.stats();
        assertTrue(stats.activeWorkers() >= 1, "Expected at least 1 active worker");

        finish.countDown();
    }

    // -----------------------------------------------------------------------

    private Task<String> task(String name, int priority,
                               List<String> order, CountDownLatch latch) {
        return Task.<String>builder(String.class)
                .payload(name)
                .priority(priority)
                .handler((ctx, p) -> {
                    order.add(p);
                    latch.countDown();
                })
                .build();
    }
}
