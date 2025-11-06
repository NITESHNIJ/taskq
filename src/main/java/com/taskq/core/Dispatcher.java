package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Scheduler that polls the {@link ThreadSafePriorityTaskHeap} every 100 ms
 * and forwards ready tasks to the {@link WorkerPool}'s bounded work queue.
 *
 * <p>A task is "ready" when its {@code nextRunAt <= now}. Delayed retry tasks
 * sit in the heap until this goroutine picks them up, which gives ~100 ms
 * scheduling granularity — more than sufficient for backoff delays measured
 * in seconds or minutes.
 *
 * <p>When the work queue is full (backpressure), the dispatcher simply skips
 * that dispatch cycle and retries on the next tick. The task stays in the
 * heap; no work is lost.
 */
public final class Dispatcher<T> {

    private static final Logger log = LoggerFactory.getLogger(Dispatcher.class);
    private static final long POLL_INTERVAL_MS = 100L;

    private final ThreadSafePriorityTaskHeap<T> heap;
    private final WorkerPool<T> workerPool;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean paused  = new AtomicBoolean(false);
    private ScheduledExecutorService scheduler;

    public Dispatcher(ThreadSafePriorityTaskHeap<T> heap, WorkerPool<T> workerPool) {
        this.heap       = heap;
        this.workerPool = workerPool;
    }

    /** Start the 100 ms dispatch loop. Idempotent. */
    public void start() {
        if (!running.compareAndSet(false, true)) return;

        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "taskq-dispatcher");
            t.setDaemon(true);
            return t;
        });

        scheduler.scheduleWithFixedDelay(
                this::dispatchReady,
                0,
                POLL_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
        log.info("Dispatcher started (poll interval {}ms)", POLL_INTERVAL_MS);
    }

    /** Stop the dispatch loop. Outstanding tasks remain in the heap. */
    public void stop() {
        if (!running.compareAndSet(true, false)) return;
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(1, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Dispatcher stopped");
    }

    /**
     * Trigger an immediate dispatch pass outside of the regular 100ms schedule.
     * Called by {@link RetryScheduler} when a delayed retry task becomes due.
     */
    public void triggerDispatch() {
        if (running.get()) {
            scheduler.submit(this::dispatchReady);
        }
    }

    // -----------------------------------------------------------------------

    /** Pause or resume task dispatch without stopping the scheduler thread. */
    public void setPaused(boolean value) {
        paused.set(value);
        log.info("Dispatcher {}", value ? "paused" : "resumed");
    }

    public boolean isPaused() { return paused.get(); }

    private void dispatchReady() {
        if (!running.get()) return;
        if (paused.get()) return;
        try {
            Task<T> task;
            while ((task = heap.pollReady()) != null) {
                boolean accepted = workerPool.submit(task);
                if (!accepted) {
                    // work queue full — put task back and wait for next tick
                    heap.push(task);
                    log.debug("Work queue full, task {} returned to heap", task.getId());
                    break;
                }
            }
        } catch (Exception e) {
            // catch-all so a bug here never kills the scheduler thread
            log.error("Dispatcher tick failed", e);
        }
    }
}
