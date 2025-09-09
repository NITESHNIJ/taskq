package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Classifies a {@link Throwable} thrown by a handler and routes it to the
 * correct outcome: success (unreachable here), retry, or immediate DLQ.
 *
 * <p>Centralising this logic prevents the two separate catch sites in
 * {@link WorkerPool} and {@link TaskExecutor} from drifting out of sync.
 */
public final class WorkerExceptionHandler<T> {

    private static final Logger log = LoggerFactory.getLogger(WorkerExceptionHandler.class);

    private final RetryManager<T> retryManager;

    public WorkerExceptionHandler(RetryManager<T> retryManager) {
        this.retryManager = retryManager;
    }

    /**
     * Route a handler failure to retry or DLQ.
     *
     * <p>Rules (evaluated in order):
     * <ol>
     *   <li>{@link NonRetryableException} → immediate DLQ, no backoff
     *   <li>{@link TaskTimeoutException}  → retryable (transient)
     *   <li>Any other {@link Exception}   → retryable
     *   <li>Any {@link Error} (OOM, etc.) → retryable but logged at ERROR
     *       to surface JVM-level issues; the task should not be silently lost
     * </ol>
     */
    public void handle(Task<T> task, Throwable t) {
        task.setLastError(summarise(t));

        if (t instanceof NonRetryableException nre) {
            log.warn("[task={}] non-retryable failure, routing to DLQ: {}",
                    task.getId(), nre.getMessage());
            retryManager.onNonRetryableFailure(task, nre);
            return;
        }

        if (t instanceof Error) {
            log.error("[task={}] unrecoverable JVM error, re-queuing for retry: {}",
                    task.getId(), t.toString(), t);
        } else {
            log.debug("[task={}] attempt {}/{} failed: {}",
                    task.getId(), task.getAttempts(),
                    task.getRetryPolicy().getMaxAttempts(), t.toString());
        }

        retryManager.onFailure(task, t);
    }

    private String summarise(Throwable t) {
        String msg = t.getMessage();
        return (msg != null && !msg.isBlank()) ? msg : t.getClass().getSimpleName();
    }
}
