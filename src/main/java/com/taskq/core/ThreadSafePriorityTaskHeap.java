package com.taskq.core;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe wrapper around {@link PriorityTaskHeap}.
 *
 * <p>A single {@link ReentrantLock} guards all heap mutations. This is the
 * only serial section of the queue — the fraction {@code S} in Amdahl's Law.
 * Lock hold time is kept minimal: heap operations are O(log n) and no I/O
 * or heavy computation happens under the lock.
 */
public final class ThreadSafePriorityTaskHeap<T> {

    private final PriorityTaskHeap<T> heap;
    private final ReentrantLock lock = new ReentrantLock();

    public ThreadSafePriorityTaskHeap() {
        this.heap = new PriorityTaskHeap<>();
    }

    public ThreadSafePriorityTaskHeap(int initialCapacity) {
        this.heap = new PriorityTaskHeap<>(initialCapacity);
    }

    /** Insert a task. Acquires lock, O(log n). */
    public void push(Task<T> task) {
        lock.lock();
        try {
            heap.push(task);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Pop the highest-priority task that is ready to run (nextRunAt &lt;= now).
     * Returns {@code null} if no ready task exists.
     */
    public Task<T> pollReady() {
        lock.lock();
        try {
            return heap.pollReady();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Unconditional pop — used during shutdown drain to flush all remaining
     * tasks regardless of their scheduled run time.
     */
    public Task<T> poll() {
        lock.lock();
        try {
            return heap.poll();
        } finally {
            lock.unlock();
        }
    }

    /** Peek without removing. Returns {@code null} if empty. */
    public Task<T> peek() {
        lock.lock();
        try {
            return heap.peek();
        } finally {
            lock.unlock();
        }
    }

    /** Remove a specific task instance. O(n) — used by the dedup store. */
    public boolean remove(Task<T> task) {
        lock.lock();
        try {
            return heap.remove(task);
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return heap.size();
        } finally {
            lock.unlock();
        }
    }

    public boolean isEmpty() {
        lock.lock();
        try {
            return heap.isEmpty();
        } finally {
            lock.unlock();
        }
    }
}
