package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Schedules delayed retry tasks for re-dispatch.
 *
 * <p>When {@link RetryManager} computes a backoff delay it sets
 * {@code task.nextRunAt} and pushes the task back to the heap.
 * The {@link Dispatcher} already handles {@code nextRunAt} via
 * {@link ThreadSafePriorityTaskHeap#pollReady()} — tasks whose
 * {@code nextRunAt} is in the future are left in the heap.
 *
 * <p>This class adds a complementary mechanism: for long delays (> 10s)
 * it schedules a one-shot {@link ScheduledFuture} that fires exactly when
 * the task becomes due, waking the dispatcher immediately instead of
 * waiting for the next 100 ms poll. This keeps short-delay retries
 * (< 100 ms) indistinguishable from new tasks while reducing latency for
 * tasks with multi-second delays.
 *
 * <p>The scheduler is optional — the queue functions correctly without it;
 * it is purely a latency optimisation for delayed retries.
 */
public final class RetryScheduler<T> {

    private static final Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    /** Delays shorter than this are handled by the Dispatcher's 100ms poll. */
    private static final long SHORT_DELAY_THRESHOLD_MS = 150L;

    private final Dispatcher<T> dispatcher;
    private final ScheduledExecutorService scheduler;

    public RetryScheduler(Dispatcher<T> dispatcher) {
        this.dispatcher = dispatcher;
        this.scheduler  = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "taskq-retry-scheduler");
            t.setDaemon(true);
            return t;
        });
    }

    /**
     * Schedule a one-shot wake-up for {@code task} at its {@code nextRunAt}.
     * If the delay is below {@link #SHORT_DELAY_THRESHOLD_MS} this is a no-op
     * — the Dispatcher's next 100 ms tick will pick it up.
     */
    public void scheduleWakeup(Task<T> task) {
        Instant nextRun = task.getNextRunAt();
        long delayMs = nextRun.toEpochMilli() - System.currentTimeMillis();

        if (delayMs <= SHORT_DELAY_THRESHOLD_MS) {
            return; // dispatcher poll handles it
        }

        scheduler.schedule(() -> {
            log.debug("[task={}] retry wakeup fired after {}ms delay", task.getId(), delayMs);
            // The task is already in the heap; this wake-up just nudges the
            // dispatcher to re-check immediately rather than waiting for its
            // next scheduled tick.
            dispatcher.triggerDispatch();
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(1, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
