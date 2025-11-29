package com.taskq.core;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Cooperative cancellation signal passed to every {@link HandlerFunc} invocation.
 *
 * <p>The worker sets this token when the per-task timeout fires.
 * Long-running handlers should poll {@link #isCancelled()} at natural
 * checkpoints (between iterations, after each I/O call) and return early
 * or throw {@link InterruptedException} when cancelled.
 *
 * <p>Polling is optional — the worker also interrupts the handler thread
 * when the timeout fires, so blocking I/O will unblock automatically.
 * Polling is useful for CPU-bound handlers that never block.
 *
 * @since 0.1.0
 */
public final class CancellationToken {

    private final AtomicBoolean cancelled = new AtomicBoolean(false);

    public boolean isCancelled() {
        return cancelled.get();
    }

    /** Called by the worker when the per-task timeout fires or shutdown begins. */
    public void cancel() {
        cancelled.set(true);
    }
}
