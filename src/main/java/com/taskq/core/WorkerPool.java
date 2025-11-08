package com.taskq.core;

import com.taskq.metrics.TaskTimer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Fixed-size pool of N worker threads that pull tasks from a bounded
 * {@link LinkedBlockingQueue} and execute them with per-task timeouts.
 *
 * <p>Workers are started in {@link #start()} and run until:
 * <ul>
 *   <li>A {@link #POISON_PILL} is dequeued (scale-down signal), or
 *   <li>{@link #shutdown(long, TimeUnit)} drains and stops all workers.
 * </ul>
 */
public final class WorkerPool<T> {

    private static final Logger log = LoggerFactory.getLogger(WorkerPool.class);

    /** Sentinel object used to signal a worker to exit (for scale-down). */
    @SuppressWarnings("rawtypes")
    static final Task POISON_PILL = buildPoisonPill();

    private final LinkedBlockingQueue<Task<T>> workQueue;
    private final RetryManager<T> retryManager;
    private final AtomicInteger activeWorkers  = new AtomicInteger(0);
    private final AtomicInteger idleWorkers    = new AtomicInteger(0);
    private final CountDownLatch shutdownLatch;
    private volatile int workerCount;
    private volatile boolean stopping = false;
    private volatile TaskTimer taskTimer;

    public WorkerPool(int workerCount, int queueCapacity, RetryManager<T> retryManager) {
        this.workerCount   = workerCount;
        this.retryManager  = retryManager;
        this.workQueue     = new LinkedBlockingQueue<>(queueCapacity);
        this.shutdownLatch = new CountDownLatch(workerCount);
    }

    public void setTaskTimer(TaskTimer timer) {
        this.taskTimer = timer;
    }

    /** Start all worker threads. Called once by {@link TaskQueue#start()}. */
    public void start() {
        for (int i = 0; i < workerCount; i++) {
            Thread t = new Thread(this::workerLoop, "taskq-worker-" + i);
            t.setDaemon(true);
            t.start();
        }
        log.info("WorkerPool started with {} workers", workerCount);
    }

    /** Submit a task to the bounded work queue. Returns false if the queue is full. */
    public boolean submit(Task<T> task) {
        return workQueue.offer(task);
    }

    /**
     * Dynamically resize the worker pool.
     *
     * <p>Scale-up (n &gt; current): starts {@code n - current} new daemon worker threads.
     * Scale-down (n &lt; current): sends {@code current - n} POISON_PILLs to the work
     * queue; each excess worker exits after finishing its in-flight task.
     *
     * @param n new worker count (must be &gt;= 1)
     * @return the previous worker count
     */
    @SuppressWarnings("unchecked")
    public synchronized int setWorkerCount(int n) {
        if (n < 1) throw new IllegalArgumentException("workerCount must be >= 1");
        int prev = workerCount;
        if (n > prev) {
            // scale up
            for (int i = prev; i < n; i++) {
                Thread t = new Thread(this::workerLoop, "taskq-worker-" + i);
                t.setDaemon(true);
                t.start();
            }
            log.info("WorkerPool scaled up {} → {}", prev, n);
        } else if (n < prev) {
            // scale down: each POISON_PILL exits one worker
            for (int i = 0; i < prev - n; i++) {
                workQueue.offer((Task<T>) POISON_PILL);
            }
            log.info("WorkerPool scaling down {} → {} (poison pills sent)", prev, n);
        }
        workerCount = n;
        return prev;
    }

    /**
     * Signal all workers to stop, wait up to {@code timeout} for them to finish
     * in-flight tasks, then return. Any tasks still in the work queue are drained
     * and returned to the caller for re-enqueue.
     */
    public void shutdown(long timeout, TimeUnit unit) throws InterruptedException {
        stopping = true;
        // send one poison pill per worker
        for (int i = 0; i < workerCount; i++) {
            //noinspection unchecked
            workQueue.offer((Task<T>) POISON_PILL, 1, TimeUnit.SECONDS);
        }
        shutdownLatch.await(timeout, unit);
    }

    public int getActiveWorkers() { return activeWorkers.get(); }
    public int getIdleWorkers()   { return idleWorkers.get(); }
    public int getQueueSize()     { return workQueue.size(); }
    public LinkedBlockingQueue<Task<T>> getWorkQueue() { return workQueue; }

    // -----------------------------------------------------------------------

    @SuppressWarnings("unchecked")
    private void workerLoop() {
        try {
            while (!stopping) {
                Task<T> task;
                try {
                    idleWorkers.incrementAndGet();
                    task = workQueue.poll(100, TimeUnit.MILLISECONDS);
                    idleWorkers.decrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }

                if (task == null) continue;
                if (task == POISON_PILL) break;

                activeWorkers.incrementAndGet();
                try {
                    executeTask(task);
                } finally {
                    activeWorkers.decrementAndGet();
                }
            }
        } finally {
            shutdownLatch.countDown();
        }
    }

    private void executeTask(Task<T> task) {
        task.incrementAttempts();
        CancellationToken token = new CancellationToken();
        long timerStart = taskTimer != null ? taskTimer.start() : 0L;

        Thread handlerThread = Thread.currentThread();
        Thread timeoutWatcher = new Thread(() -> {
            try {
                Thread.sleep(task.getTimeoutMillis());
                token.cancel();
                handlerThread.interrupt();
            } catch (InterruptedException ignored) {}
        }, "taskq-timeout-watcher");
        timeoutWatcher.setDaemon(true);
        timeoutWatcher.start();

        try {
            task.getHandler().handle(token, task.getPayload());
            Thread.interrupted();
            timeoutWatcher.interrupt();
            if (taskTimer != null) taskTimer.recordSuccess(timerStart, task.getPriority());
            retryManager.onSuccess(task);
        } catch (InterruptedException e) {
            timeoutWatcher.interrupt();
            Thread.interrupted();
            if (taskTimer != null) taskTimer.recordFailure(timerStart, task.getPriority());
            task.setLastError("Task timed out after " + task.getTimeoutMillis() + "ms");
            retryManager.onFailure(task, new TaskTimeoutException(task.getTimeoutMillis()));
        } catch (NonRetryableException e) {
            timeoutWatcher.interrupt();
            if (taskTimer != null) taskTimer.recordFailure(timerStart, task.getPriority());
            task.setLastError(e.getMessage());
            retryManager.onNonRetryableFailure(task, e);
        } catch (Exception e) {
            timeoutWatcher.interrupt();
            if (taskTimer != null) taskTimer.recordFailure(timerStart, task.getPriority());
            NonRetryableException nre = NonRetryableErrors.unwrap(e);
            if (nre != null) {
                task.setLastError(nre.getMessage());
                retryManager.onNonRetryableFailure(task, nre);
            } else {
                task.setLastError(e.getMessage());
                retryManager.onFailure(task, e);
            }
        } catch (Throwable t) {
            // catches Error and panics from handler code
            timeoutWatcher.interrupt();
            String msg = "Unhandled throwable in handler: " + t;
            log.error(msg, t);
            task.setLastError(msg);
            retryManager.onFailure(task, new RuntimeException(msg, t));
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Task buildPoisonPill() {
        return Task.builder(Void.class)
                .payload(null)
                .handler((ctx, p) -> {})
                .build();
    }
}
