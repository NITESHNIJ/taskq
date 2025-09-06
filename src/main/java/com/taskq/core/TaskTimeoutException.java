package com.taskq.core;

/** Thrown when a task's per-task timeout expires before the handler returns. */
public final class TaskTimeoutException extends RuntimeException {

    private final long timeoutMillis;

    public TaskTimeoutException(long timeoutMillis) {
        super("Task timed out after " + timeoutMillis + "ms");
        this.timeoutMillis = timeoutMillis;
    }

    public long getTimeoutMillis() { return timeoutMillis; }
}
