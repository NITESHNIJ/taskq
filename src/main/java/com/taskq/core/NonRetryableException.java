package com.taskq.core;

/**
 * Signals that a task failure is permanent and should bypass retry logic.
 *
 * <p>Throw this (or any exception whose cause chain contains a
 * {@code NonRetryableException}) from a {@link HandlerFunc} to route the
 * task directly to the {@link DeadLetterQueue} without consuming retry
 * attempts or waiting for backoff delays.
 *
 * <p>Typical use cases: invalid payload that will never become valid,
 * authentication failures, downstream resource that no longer exists.
 *
 * @see RetryManager#onNonRetryableFailure
 * @since 0.1.0
 */
public final class NonRetryableException extends RuntimeException {

    public NonRetryableException(String message) {
        super(message);
    }

    public NonRetryableException(String message, Throwable cause) {
        super(message, cause);
    }

    public NonRetryableException(Throwable cause) {
        super(cause);
    }
}
