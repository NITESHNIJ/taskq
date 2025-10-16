package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;

/**
 * Orchestrates attempt counting, backoff scheduling, and DLQ routing.
 *
 * <p>Called by {@link WorkerPool} after each handler execution:
 * <ul>
 *   <li>{@link #onSuccess(Task)} — task is done; remove from backend
 *   <li>{@link #onFailure(Task, Throwable)} — schedule retry or route to DLQ
 *   <li>{@link #onNonRetryableFailure(Task, NonRetryableException)} — immediate DLQ
 * </ul>
 *
 * <p>Retry scheduling is done by computing {@code nextRunAt = now + jitteredDelay}
 * and pushing the task back to the heap. The {@link Dispatcher} will not surface
 * it to workers until {@code nextRunAt <= now}.
 */
public class RetryManager<T> {

    private static final Logger log = LoggerFactory.getLogger(RetryManager.class);

    private final ThreadSafePriorityTaskHeap<T> heap;
    private final DeadLetterQueue<T> dlq;
    private volatile RetryScheduler<T>    retryScheduler; // wired after Dispatcher is created
    private volatile InMemoryDedupStore   dedupStore;     // wired after DedupStore is created

    public RetryManager(ThreadSafePriorityTaskHeap<T> heap, DeadLetterQueue<T> dlq) {
        this.heap = heap;
        this.dlq  = dlq;
    }

    /** Called by TaskQueue after the Dispatcher is constructed. */
    public void setRetryScheduler(RetryScheduler<T> rs) {
        this.retryScheduler = rs;
    }

    /** Called by TaskQueue after the DedupStore is constructed. */
    public void setDedupStore(InMemoryDedupStore ds) {
        this.dedupStore = ds;
    }

    private void releaseDedup(Task<T> task) {
        if (dedupStore != null && task.getIdempotencyKey() != null) {
            dedupStore.release(task.getIdempotencyKey());
        }
    }

    /** Task completed successfully — release idempotency key so re-enqueue is allowed. */
    public void onSuccess(Task<T> task) {
        log.debug("[task={}] succeeded after {} attempt(s)", task.getId(), task.getAttempts());
        releaseDedup(task);
    }

    /**
     * Task failed with a retryable exception.
     *
     * <p>If attempts exhausted → DLQ. Otherwise compute jittered backoff,
     * set {@code task.nextRunAt}, and push back to heap.
     */
    public void onFailure(Task<T> task, Throwable cause) {
        RetryPolicy policy = task.getRetryPolicy();

        if (task.getAttempts() >= policy.getMaxAttempts()) {
            String reason = summarise(cause);
            log.warn("[task={}] exhausted {} attempts, routing to DLQ: {}",
                    task.getId(), policy.getMaxAttempts(), reason);
            task.setLastError(reason);
            dlq.add(task, reason);
            releaseDedup(task);
            return;
        }

        JitteredBackoff backoff = JitteredBackoff.from(policy);
        java.time.Duration delay = backoff.delayFor(task.getAttempts());
        Instant nextRun = Instant.now().plus(delay);
        task.setNextRunAt(nextRun);
        task.setLastError(summarise(cause));

        log.debug("[task={}] attempt {}/{} failed ({}), retry in {}ms",
                task.getId(), task.getAttempts(), policy.getMaxAttempts(),
                cause.getClass().getSimpleName(), delay.toMillis());

        heap.push(task);
        if (retryScheduler != null) {
            retryScheduler.scheduleWakeup(task);
        }
    }

    /**
     * Task threw {@link NonRetryableException} — skip backoff, go to DLQ immediately.
     */
    public void onNonRetryableFailure(Task<T> task, NonRetryableException cause) {
        String reason = summarise(cause);
        log.warn("[task={}] non-retryable failure after {} attempt(s), routing to DLQ: {}",
                task.getId(), task.getAttempts(), reason);
        task.setLastError(reason);
        dlq.add(task, reason);
        releaseDedup(task);
    }

    private String summarise(Throwable t) {
        if (t == null) return "unknown";
        String msg = t.getMessage();
        return (msg != null && !msg.isBlank()) ? msg : t.getClass().getSimpleName();
    }
}
