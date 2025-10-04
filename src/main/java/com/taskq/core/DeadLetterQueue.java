package com.taskq.core;

import java.time.Instant;
import java.util.*;

/**
 * Bounded FIFO dead-letter queue for tasks that exhausted all retry attempts
 * or threw a {@link NonRetryableException}.
 *
 * <p>When the queue reaches {@code maxSize}, the oldest entry is evicted to
 * make room — the DLQ should never grow unboundedly. Operators should alert
 * on non-zero DLQ depth and replay or discard entries.
 *
 * <p>All methods are {@code synchronized} — the DLQ is rarely accessed
 * (only on permanent failure or admin replay) so a simple monitor lock is
 * sufficient and avoids false sharing with the hot worker path.
 */
public class DeadLetterQueue<T> {

    /** Immutable snapshot of a failed task stored in the DLQ. */
    public record Entry<T>(
            String taskId,
            String idempotencyKey,
            int priority,
            T payload,
            String failureReason,
            int attemptsMade,
            Instant failedAt
    ) {}

    private final int maxSize;
    private final ArrayDeque<Entry<T>> entries;

    public DeadLetterQueue(int maxSize) {
        if (maxSize < 1) throw new IllegalArgumentException("maxSize must be >= 1");
        this.maxSize = maxSize;
        this.entries = new ArrayDeque<>(Math.min(maxSize, 1024));
    }

    /**
     * Add a failed task to the DLQ. If the DLQ is at capacity the oldest
     * entry is evicted first.
     */
    public synchronized void add(Task<T> task, String reason) {
        if (entries.size() >= maxSize) {
            entries.pollFirst(); // evict oldest to stay bounded
        }
        entries.addLast(new Entry<>(
                task.getId(),
                task.getIdempotencyKey(),
                task.getPriority(),
                task.getPayload(),
                reason,
                task.getAttempts(),
                Instant.now()
        ));
    }

    /** Return a snapshot of all DLQ entries (oldest first). */
    public synchronized List<Entry<T>> list() {
        return new ArrayList<>(entries);
    }

    /**
     * Return a paginated view of DLQ entries.
     *
     * @param offset zero-based start index
     * @param limit  max entries to return
     */
    public synchronized List<Entry<T>> list(int offset, int limit) {
        List<Entry<T>> all = new ArrayList<>(entries);
        int from = Math.min(offset, all.size());
        int to   = Math.min(from + limit, all.size());
        return all.subList(from, to);
    }

    /**
     * Find and remove a DLQ entry by task ID.
     *
     * @return the removed entry, or {@code null} if not found
     */
    public synchronized Entry<T> remove(String taskId) {
        Iterator<Entry<T>> it = entries.iterator();
        while (it.hasNext()) {
            Entry<T> e = it.next();
            if (e.taskId().equals(taskId)) {
                it.remove();
                return e;
            }
        }
        return null;
    }

    /** Remove all entries. */
    public synchronized void clear() {
        entries.clear();
    }

    public synchronized int size() {
        return entries.size();
    }

    public synchronized boolean isEmpty() {
        return entries.isEmpty();
    }

    public int getMaxSize() { return maxSize; }
}
