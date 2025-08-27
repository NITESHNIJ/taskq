package com.taskq.core;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Lightweight cancellation signal passed to every handler invocation.
 * Handlers should poll {@link #isCancelled()} in long loops to honour
 * per-task timeouts and graceful shutdown.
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
