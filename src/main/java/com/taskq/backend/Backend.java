package com.taskq.backend;

import com.taskq.core.DeadLetterQueue;
import com.taskq.core.Task;

import java.util.List;

/**
 * Persistence abstraction for {@link com.taskq.core.TaskQueue}.
 *
 * <p>All methods are synchronous (blocking). Callers are worker threads or the
 * queue lifecycle; they tolerate I/O latency but not unbounded blocking — each
 * backend implementation should respect reasonable timeouts.
 *
 * <p>The interface is typed on {@code T} (the payload type) to allow compile-time
 * safety in the generic {@link com.taskq.core.TaskQueue}. Implementations that
 * serialise {@code T} (H2, Redis) use Jackson; the in-memory backend stores the
 * reference directly.
 *
 * <p>Backends are optional — the queue runs fully in-memory with no persistence
 * if no backend is configured. Persistence enables crash recovery: on startup,
 * {@link #listPending()} re-hydrates the priority heap with tasks that were
 * in-flight at the previous shutdown.
 *
 * @param <T> the payload type of tasks managed by this backend
 */
public interface Backend<T> {

    /**
     * Persist a task that has just been enqueued or updated (e.g. after a retry
     * delay is set). Idempotent — calling save() on an existing id overwrites.
     */
    void save(Task<T> task);

    /**
     * Load a task by ID. Returns {@code null} if not found.
     */
    Task<T> load(String id);

    /**
     * Remove a successfully completed task from the backend.
     * Silently ignored if the task is not present.
     */
    void delete(String id);

    /**
     * Return all tasks that were pending or in-flight at the last shutdown,
     * to be re-hydrated into the priority heap on restart.
     */
    List<Task<T>> listPending();

    /**
     * Persist a dead-letter queue entry.
     */
    void saveDLQ(DeadLetterQueue.Entry<T> entry);

    /**
     * Return all DLQ entries, ordered oldest-first.
     */
    List<DeadLetterQueue.Entry<T>> listDLQ();

    /**
     * Remove a DLQ entry by task ID.
     * Returns {@code true} if found and removed, {@code false} otherwise.
     */
    boolean deleteDLQ(String taskId);

    /**
     * Flush pending writes and release resources (e.g. close DB connections).
     * Called by {@link com.taskq.core.TaskQueue#close(long)}.
     */
    void close();
}
