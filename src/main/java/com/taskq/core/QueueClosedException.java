package com.taskq.core;

/**
 * Thrown by {@link TaskQueue#enqueue(Task)} after {@link TaskQueue#close(long)} has been called.
 *
 * <p>Callers should treat this as a hard stop — the queue will not accept
 * new tasks even if close() is still draining in-flight work.
 *
 * @since 0.1.0
 */
public final class QueueClosedException extends RuntimeException {
    public QueueClosedException() {
        super("Queue is closed — no new tasks accepted");
    }
}
