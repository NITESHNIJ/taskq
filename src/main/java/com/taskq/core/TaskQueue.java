package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Entry point for the taskq library.
 *
 * <p>Lifecycle:
 * <pre>
 *   TaskQueue&lt;EmailPayload&gt; q = TaskQueue.&lt;EmailPayload&gt;builder()
 *       .workerCount(8)
 *       .build();
 *   q.start();
 *   q.enqueue(task);
 *   ...
 *   q.close(5_000); // drain timeout ms
 * </pre>
 */
public final class TaskQueue<T> {

    private static final Logger log = LoggerFactory.getLogger(TaskQueue.class);

    private final ThreadSafePriorityTaskHeap<T> heap;
    private final DeadLetterQueue<T> dlq;
    private final RetryManager<T> retryManager;
    private final WorkerPool<T> workerPool;
    private final Dispatcher<T> dispatcher;
    private final AtomicBoolean closing = new AtomicBoolean(false);
    private final AtomicBoolean started = new AtomicBoolean(false);

    private TaskQueue(Builder<T> b) {
        this.heap        = new ThreadSafePriorityTaskHeap<>(b.initialCapacity);
        this.dlq         = new DeadLetterQueue<>(b.dlqMaxSize);
        this.retryManager = new RetryManager<>(heap, dlq);
        this.workerPool  = new WorkerPool<>(b.workerCount, b.workerCount * 2, retryManager);
        this.dispatcher  = new Dispatcher<>(heap, workerPool);
    }

    // -----------------------------------------------------------------------
    // Lifecycle

    /**
     * Start the dispatcher and worker pool. Must be called before
     * {@link #enqueue(Task)}.
     */
    public void start() {
        if (!started.compareAndSet(false, true)) {
            throw new IllegalStateException("Queue already started");
        }
        workerPool.start();
        dispatcher.start();
        log.info("TaskQueue started");
    }

    /**
     * Gracefully shut down the queue.
     *
     * <ol>
     *   <li>Sets closing flag — further enqueue() calls throw {@link QueueClosedException}
     *   <li>Stops the dispatcher — no new tasks leave the heap
     *   <li>Waits up to {@code drainTimeoutMs} for in-flight workers to finish
     * </ol>
     *
     * @param drainTimeoutMs maximum milliseconds to wait for in-flight tasks
     */
    public void close(long drainTimeoutMs) {
        if (!closing.compareAndSet(false, true)) return;
        log.info("TaskQueue shutting down (drain timeout {}ms)", drainTimeoutMs);
        dispatcher.stop();
        try {
            workerPool.shutdown(drainTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while waiting for workers to drain");
        }
        log.info("TaskQueue shut down");
    }

    // -----------------------------------------------------------------------
    // Public API

    /**
     * Enqueue a task. Thread-safe. Returns immediately after pushing to heap.
     *
     * @throws QueueClosedException if {@link #close(long)} has been called
     */
    public void enqueue(Task<T> task) {
        if (closing.get()) throw new QueueClosedException();
        heap.push(task);
    }

    /** Current runtime statistics snapshot. */
    public QueueStats stats() {
        return new QueueStats(
                heap.size(),
                dlq.size(),
                workerPool.getActiveWorkers(),
                workerPool.getIdleWorkers(),
                workerPool.getQueueSize()
        );
    }

    public DeadLetterQueue<T> deadLetterQueue() { return dlq; }

    // -----------------------------------------------------------------------
    // Builder

    public static <T> Builder<T> builder() { return new Builder<>(); }

    public static final class Builder<T> {
        private int workerCount    = Runtime.getRuntime().availableProcessors();
        private int initialCapacity = 256;
        private int dlqMaxSize     = 10_000;

        public Builder<T> workerCount(int v)     { this.workerCount = v;     return this; }
        public Builder<T> initialCapacity(int v) { this.initialCapacity = v; return this; }
        public Builder<T> dlqMaxSize(int v)      { this.dlqMaxSize = v;      return this; }

        public TaskQueue<T> build() {
            if (workerCount < 1) throw new IllegalArgumentException("workerCount must be >= 1");
            return new TaskQueue<>(this);
        }
    }
}
