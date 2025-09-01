package com.taskq.core;

import java.time.Instant;
import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * Max-heap ordered by task priority. When two tasks share the same priority,
 * the one enqueued earlier (smaller {@code enqueuedAt}) is dequeued first —
 * giving FIFO behaviour within a priority band.
 *
 * <p>Thread-safety is NOT provided here; callers must hold the lock in
 * {@link ThreadSafePriorityTaskHeap}.
 */
public final class PriorityTaskHeap<T> {

    /**
     * Higher priority value → dequeued first.
     * Equal priority → earlier enqueuedAt wins (FIFO within band).
     */
    private static final Comparator<Task<?>> TASK_ORDER = Comparator
            .comparingInt(Task<?>::getPriority).reversed()
            .thenComparing(Task::getEnqueuedAt);

    private final PriorityQueue<Task<T>> heap;

    public PriorityTaskHeap() {
        this.heap = new PriorityQueue<>(TASK_ORDER);
    }

    public PriorityTaskHeap(int initialCapacity) {
        this.heap = new PriorityQueue<>(initialCapacity, TASK_ORDER);
    }

    /** Insert a task into the heap. O(log n). */
    public void push(Task<T> task) {
        heap.offer(task);
    }

    /**
     * Remove and return the highest-priority task whose
     * {@code nextRunAt} is not in the future. Returns {@code null}
     * if no ready task exists.
     *
     * <p>Tasks whose {@code nextRunAt > now} remain in the heap and will
     * be picked up by the dispatcher once they become due.
     */
    public Task<T> pollReady() {
        Instant now = Instant.now();
        // Peek first — avoid draining and re-inserting when no ready task
        Task<T> head = heap.peek();
        if (head == null || head.getNextRunAt().isAfter(now)) {
            return null;
        }
        return heap.poll();
    }

    /**
     * Unconditional pop regardless of {@code nextRunAt}.
     * Used during shutdown drain.
     */
    public Task<T> poll() {
        return heap.poll();
    }

    /** Peek without removing. Returns {@code null} if empty. */
    public Task<T> peek() {
        return heap.peek();
    }

    public int size() {
        return heap.size();
    }

    public boolean isEmpty() {
        return heap.isEmpty();
    }

    /** Remove a specific task by identity (used for dedup eviction). O(n). */
    public boolean remove(Task<T> task) {
        return heap.remove(task);
    }
}
