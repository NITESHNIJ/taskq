package com.taskq.core;

/** Thrown by {@link TaskQueue#enqueue(Task)} after {@code close()} has been called. */
public final class QueueClosedException extends RuntimeException {
    public QueueClosedException() {
        super("Queue is closed — no new tasks accepted");
    }
}
