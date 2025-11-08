package com.taskq.core;

import com.taskq.backend.Backend;
import com.taskq.backend.BackendRecovery;
import com.taskq.metrics.QueueMetrics;
import com.taskq.metrics.TaskTimer;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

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
    private final AtomicBoolean closing    = new AtomicBoolean(false);
    private final AtomicBoolean started    = new AtomicBoolean(false);
    private final AtomicLong enqueuedTotal = new AtomicLong(0);

    private final InMemoryDedupStore dedupStore;
    private final DedupStoreEvictor  dedupEvictor;
    private final Backend<T>         backend;
    private final QueueMetrics       metrics;

    private TaskQueue(Builder<T> b) {
        this.heap         = new ThreadSafePriorityTaskHeap<>(b.initialCapacity);
        this.dlq          = new DeadLetterQueue<>(b.dlqMaxSize);
        this.retryManager = new RetryManager<>(heap, dlq);
        this.workerPool   = new WorkerPool<>(b.workerCount, b.workerCount * 2, retryManager);
        this.dispatcher   = new Dispatcher<>(heap, workerPool);
        this.retryManager.setRetryScheduler(new RetryScheduler<>(dispatcher));

        this.dedupStore   = new InMemoryDedupStore(b.dedupTtl);
        this.dedupEvictor = new DedupStoreEvictor(dedupStore, b.dedupEvictIntervalSeconds);
        this.retryManager.setDedupStore(dedupStore);

        this.backend = b.backend;
        if (this.backend != null) {
            this.retryManager.setBackend(this.backend);
        }

        this.metrics = new QueueMetrics(b.meterRegistry);
        this.retryManager.setMetrics(this.metrics);
        this.workerPool.setTaskTimer(new TaskTimer(b.meterRegistry));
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
        // crash recovery — re-hydrate heap before accepting new tasks
        if (backend != null) {
            new BackendRecovery<>(backend, heap).recover();
        }

        workerPool.start();
        dispatcher.start();
        dedupEvictor.start();
        metrics.bindGauges(this::stats);
        log.info("TaskQueue started");
    }

    /**
     * Gracefully shut down the queue.
     *
     * <ol>
     *   <li>Sets {@code closing} AtomicBoolean — enqueue() throws immediately
     *   <li>Stops the Dispatcher — no more tasks leave the heap
     *   <li>Calls WorkerPool.shutdown(drainTimeoutMs) — sends one POISON_PILL per worker,
     *       then awaits the CountDownLatch; workers finish their current task before exiting
     *   <li>Any tasks still in the WorkerPool's work queue (not yet picked up by a worker)
     *       are drained back into the heap so they survive a restart via backend recovery
     * </ol>
     *
     * <p>Idempotent — subsequent calls after the first are no-ops.
     *
     * @param drainTimeoutMs maximum milliseconds to wait for in-flight tasks to complete
     */
    public void close(long drainTimeoutMs) {
        if (!closing.compareAndSet(false, true)) return;

        long closeStart = System.currentTimeMillis();
        log.info("TaskQueue closing — drain timeout {}ms, heap={}, active workers={}",
                drainTimeoutMs, heap.size(), workerPool.getActiveWorkers());

        // 1. Stop background services
        dispatcher.stop();
        dedupEvictor.stop();

        // 2. Drain the work queue back to the heap before sending poison pills.
        //    Tasks in the work queue are already past the heap but not yet executing;
        //    returning them to the heap lets them be recovered via backend on restart.
        List<Task<T>> unstarted = new ArrayList<>();
        workerPool.getWorkQueue().drainTo(unstarted);
        int drained = 0;
        for (Task<T> t : unstarted) {
            //noinspection unchecked
            if (t != WorkerPool.POISON_PILL) {
                heap.push(t);
                drained++;
            }
        }
        if (drained > 0) {
            log.info("Returned {} unstarted tasks from work queue to heap", drained);
        }

        // 3. Wait for in-flight workers to finish
        try {
            workerPool.shutdown(drainTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Interrupted while draining workers");
        }

        if (backend != null) backend.close();

        long elapsed = System.currentTimeMillis() - closeStart;
        log.info("TaskQueue closed in {}ms — remaining heap={}, dlq={}",
                elapsed, heap.size(), dlq.size());
    }

    // -----------------------------------------------------------------------
    // Public API

    /**
     * Enqueue a task. Thread-safe. Returns immediately after pushing to heap.
     *
     * <p>Guards (evaluated in order):
     * <ol>
     *   <li>Closing flag — throws {@link QueueClosedException} if set
     *   <li>Null task guard
     *   <li>Idempotency key check — throws {@link DuplicateTaskException} if key
     *       already exists in the dedup store (wired in Phase 3)
     * </ol>
     *
     * @throws QueueClosedException   if {@link #close(long)} has been called
     * @throws DuplicateTaskException if the task's idempotency key is already active
     */
    public void enqueue(Task<T> task) {
        if (closing.get()) throw new QueueClosedException();
        if (task == null) throw new IllegalArgumentException("task must not be null");

        // idempotency key deduplication
        if (task.getIdempotencyKey() != null) {
            if (!dedupStore.register(task.getIdempotencyKey())) {
                metrics.recordDedupHit();
                throw new DuplicateTaskException(task.getIdempotencyKey());
            }
        }

        heap.push(task);
        enqueuedTotal.incrementAndGet();
        metrics.recordEnqueued();
        log.debug("[task={}] enqueued priority={}", task.getId(), task.getPriority());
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

    /** Total number of tasks enqueued since start (monotonically increasing). */
    public long enqueuedTotal() { return enqueuedTotal.get(); }

    public DeadLetterQueue<T> deadLetterQueue() { return dlq; }

    /** Expose dispatcher for admin pause/resume. */
    public Dispatcher<T> dispatcher() { return dispatcher; }

    /** Expose worker pool for dynamic scaling via admin panel. */
    public WorkerPool<T> workerPool() { return workerPool; }

    /**
     * Re-enqueue a single DLQ entry by task ID, resetting its attempt counter.
     *
     * @param taskId the ID of the DLQ entry to replay
     * @param handler the handler to use for re-execution (original is not stored in DLQ)
     * @return {@code true} if the entry was found and re-enqueued
     * @throws QueueClosedException if the queue is shutting down
     */
    public boolean replayDLQ(String taskId, HandlerFunc<T> handler) {
        if (closing.get()) throw new QueueClosedException();
        DeadLetterQueue.Entry<T> entry = dlq.remove(taskId);
        if (entry == null) return false;

        Task<T> replayed = Task.<T>builder(null)
                .id(entry.taskId())
                .idempotencyKey(entry.idempotencyKey())
                .priority(entry.priority())
                .payload(entry.payload())
                .handler(handler)
                .retryPolicy(RetryPolicy.DEFAULT)
                .build();

        heap.push(replayed);
        log.info("[task={}] replayed from DLQ", taskId);
        return true;
    }

    /**
     * Re-enqueue all DLQ entries, resetting attempt counters on each.
     *
     * @param handler the handler to use for all replayed tasks
     * @return number of tasks re-enqueued
     * @throws QueueClosedException if the queue is shutting down
     */
    public int replayAllDLQ(HandlerFunc<T> handler) {
        if (closing.get()) throw new QueueClosedException();
        List<DeadLetterQueue.Entry<T>> all = dlq.list();
        dlq.clear();
        int count = 0;
        for (DeadLetterQueue.Entry<T> entry : all) {
            Task<T> replayed = Task.<T>builder(null)
                    .id(entry.taskId())
                    .idempotencyKey(entry.idempotencyKey())
                    .priority(entry.priority())
                    .payload(entry.payload())
                    .handler(handler)
                    .retryPolicy(RetryPolicy.DEFAULT)
                    .build();
            heap.push(replayed);
            count++;
        }
        log.info("Replayed {} tasks from DLQ", count);
        return count;
    }

    // -----------------------------------------------------------------------
    // Builder

    public static <T> Builder<T> builder() { return new Builder<>(); }

    public static final class Builder<T> {
        private int      workerCount               = Runtime.getRuntime().availableProcessors();
        private int      initialCapacity            = 256;
        private int      dlqMaxSize                = 10_000;
        private java.time.Duration dedupTtl        = InMemoryDedupStore.DEFAULT_TTL;
        private long     dedupEvictIntervalSeconds  = 60L;
        private Backend<T>    backend              = null;
        private MeterRegistry meterRegistry        = new SimpleMeterRegistry();

        public Builder<T> workerCount(int v)               { this.workerCount = v;              return this; }
        public Builder<T> initialCapacity(int v)            { this.initialCapacity = v;          return this; }
        public Builder<T> dlqMaxSize(int v)                { this.dlqMaxSize = v;               return this; }
        public Builder<T> dedupTtl(java.time.Duration v)   { this.dedupTtl = v;                return this; }
        public Builder<T> dedupEvictInterval(long seconds) { this.dedupEvictIntervalSeconds = seconds; return this; }
        public Builder<T> backend(Backend<T> v)            { this.backend = v;                  return this; }
        public Builder<T> meterRegistry(MeterRegistry v)  { this.meterRegistry = v;            return this; }

        public TaskQueue<T> build() {
            if (workerCount < 1) throw new IllegalArgumentException("workerCount must be >= 1");
            return new TaskQueue<>(this);
        }
    }
}
