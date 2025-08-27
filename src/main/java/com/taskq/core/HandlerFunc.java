package com.taskq.core;

import java.util.concurrent.CancellationException;

/**
 * Functional interface for task handlers. Implementations perform the actual
 * work for a task. The context is cancelled when the per-task timeout fires.
 */
@FunctionalInterface
public interface HandlerFunc<T> {

    /**
     * Execute the task logic.
     *
     * @param ctx     cancellation token — check {@link CancellationToken#isCancelled()}
     *                periodically in long-running handlers
     * @param payload the typed task payload
     * @throws Exception on failure; retryable unless wrapped in {@link NonRetryableException}
     * @throws CancellationException if the handler detects cancellation itself
     */
    void handle(CancellationToken ctx, T payload) throws Exception;
}
