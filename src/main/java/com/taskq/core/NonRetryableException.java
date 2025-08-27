package com.taskq.core;

/**
 * Wrap any exception in this to signal that the task should be moved
 * to the dead-letter queue immediately without consuming retry attempts.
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
