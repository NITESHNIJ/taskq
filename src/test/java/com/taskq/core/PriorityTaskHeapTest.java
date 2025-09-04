package com.taskq.core;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class PriorityTaskHeapTest {

    private static Task<String> task(int priority, String payload) {
        return Task.<String>builder(String.class)
                .priority(priority)
                .payload(payload)
                .handler((ctx, p) -> {})
                .build();
    }

    @Test
    void pollReady_returnsHighestPriorityFirst() {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>();
        heap.push(task(1, "low"));
        heap.push(task(10, "high"));
        heap.push(task(5, "medium"));

        assertEquals("high",   heap.pollReady().getPayload());
        assertEquals("medium", heap.pollReady().getPayload());
        assertEquals("low",    heap.pollReady().getPayload());
        assertNull(heap.pollReady());
    }

    @Test
    void pollReady_fifoWithinSamePriority() throws InterruptedException {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>();
        Task<String> first  = task(5, "first");
        Thread.sleep(2); // ensure distinct enqueuedAt
        Task<String> second = task(5, "second");
        Thread.sleep(2);
        Task<String> third  = task(5, "third");

        heap.push(third);
        heap.push(first);
        heap.push(second);

        assertEquals("first",  heap.pollReady().getPayload());
        assertEquals("second", heap.pollReady().getPayload());
        assertEquals("third",  heap.pollReady().getPayload());
    }

    @Test
    void pollReady_skipsDelayedTasks() {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>();

        Task<String> ready   = task(5, "ready");
        Task<String> delayed = task(10, "delayed"); // higher priority but not yet due
        delayed.setNextRunAt(java.time.Instant.now().plusSeconds(60));

        heap.push(delayed);
        heap.push(ready);

        // delayed task should not come out even though it has higher priority
        Task<String> popped = heap.pollReady();
        assertNotNull(popped);
        assertEquals("ready", popped.getPayload());
        // delayed task is still in the heap
        assertEquals(1, heap.size());
    }

    @Test
    void randomPriorities_alwaysDequeuesDescending() {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>(1024);
        Random rng = new Random(42);

        for (int i = 0; i < 1000; i++) {
            heap.push(task(rng.nextInt(100), "payload-" + i));
        }

        List<Integer> dequeued = new ArrayList<>(1000);
        Task<String> t;
        while ((t = heap.pollReady()) != null) {
            dequeued.add(t.getPriority());
        }

        assertEquals(1000, dequeued.size());
        for (int i = 1; i < dequeued.size(); i++) {
            assertTrue(dequeued.get(i - 1) >= dequeued.get(i),
                    "priority order violated at index " + i +
                    ": " + dequeued.get(i - 1) + " < " + dequeued.get(i));
        }
    }

    @Test
    void remove_evictsSpecificTask() {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>();
        Task<String> t1 = task(5, "keep");
        Task<String> t2 = task(5, "evict");
        heap.push(t1);
        heap.push(t2);

        assertTrue(heap.remove(t2));
        assertEquals(1, heap.size());
        assertEquals("keep", heap.pollReady().getPayload());
    }

    @Test
    void size_andIsEmpty_reflectState() {
        ThreadSafePriorityTaskHeap<String> heap = new ThreadSafePriorityTaskHeap<>();
        assertTrue(heap.isEmpty());
        assertEquals(0, heap.size());

        heap.push(task(1, "a"));
        assertFalse(heap.isEmpty());
        assertEquals(1, heap.size());

        heap.pollReady();
        assertTrue(heap.isEmpty());
    }
}
