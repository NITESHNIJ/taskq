package com.taskq.core;

/**
 * Thrown by {@link TaskQueue#enqueue(Task)} when the task's idempotency key
 * is already registered in the {@link DedupStore} — indicating the task is
 * already queued or in-flight.
 */
public final class DuplicateTaskException extends RuntimeException {

    private final String idempotencyKey;

    public DuplicateTaskException(String idempotencyKey) {
        super("Task with idempotency key '" + idempotencyKey + "' is already active");
        this.idempotencyKey = idempotencyKey;
    }

    public String getIdempotencyKey() { return idempotencyKey; }
}
