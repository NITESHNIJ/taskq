package com.taskq.core;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

/**
 * Placeholder — full implementation in commit 22 (dlq phase).
 * Provides just enough API for RetryManager and WorkerPool to compile.
 */
public class DeadLetterQueue<T> {

    public record Entry<T>(Task<T> task, String reason, Instant failedAt) {}

    private final int maxSize;
    private final ArrayDeque<Entry<T>> entries;

    public DeadLetterQueue(int maxSize) {
        this.maxSize = maxSize;
        this.entries = new ArrayDeque<>(maxSize);
    }

    public synchronized void add(Task<T> task, String reason) {
        if (entries.size() >= maxSize) {
            entries.pollFirst(); // evict oldest
        }
        entries.addLast(new Entry<>(task, reason, Instant.now()));
    }

    public synchronized List<Entry<T>> list() {
        return new ArrayList<>(entries);
    }

    public synchronized int size() {
        return entries.size();
    }
}
