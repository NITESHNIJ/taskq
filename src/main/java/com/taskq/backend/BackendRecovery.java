package com.taskq.backend;

import com.taskq.core.Task;
import com.taskq.core.ThreadSafePriorityTaskHeap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Re-hydrates the priority heap from a durable backend on queue startup.
 *
 * <p>Called by {@link com.taskq.core.TaskQueue#start()} when a non-null backend
 * is configured. Loads all tasks that were pending or in-flight at the previous
 * shutdown via {@link Backend#listPending()} and pushes them back into the heap.
 *
 * <p>Tasks that were in-flight at crash time are treated as failed on their
 * first execution after recovery — the attempt counter was already incremented
 * before the crash so they will eventually exhaust retries or succeed.
 *
 * <p>The caller is responsible for re-registering handlers on recovered tasks
 * (via a registry or explicit mapping), since handlers are not serialisable.
 */
public final class BackendRecovery<T> {

    private static final Logger log = LoggerFactory.getLogger(BackendRecovery.class);

    private final Backend<T> backend;
    private final ThreadSafePriorityTaskHeap<T> heap;

    public BackendRecovery(Backend<T> backend, ThreadSafePriorityTaskHeap<T> heap) {
        this.backend = backend;
        this.heap    = heap;
    }

    /**
     * Load all pending tasks from the backend and push them to the heap.
     *
     * @return number of tasks recovered
     */
    public int recover() {
        List<Task<T>> pending;
        try {
            pending = backend.listPending();
        } catch (Exception e) {
            log.error("Backend recovery failed — could not load pending tasks", e);
            return 0;
        }

        if (pending.isEmpty()) {
            log.info("Backend recovery: no pending tasks found");
            return 0;
        }

        int recovered = 0;
        for (Task<T> task : pending) {
            try {
                heap.push(task);
                recovered++;
            } catch (Exception e) {
                log.warn("Failed to recover task {}: {}", task.getId(), e.getMessage());
            }
        }

        log.info("Backend recovery complete: {} task(s) re-enqueued into heap", recovered);
        return recovered;
    }
}
