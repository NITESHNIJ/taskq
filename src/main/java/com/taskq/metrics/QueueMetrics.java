package com.taskq.metrics;

import com.taskq.core.QueueStats;
import io.micrometer.core.instrument.*;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Micrometer-based metrics for the task queue.
 *
 * <p>Counters and gauges registered here map 1-to-1 with the Prometheus
 * metrics documented in the design doc (section 8.1):
 *
 * <pre>
 *   tasks_enqueued_total{priority}      Counter
 *   tasks_completed_total{result}       Counter   result: success|failed|dlq|cancelled
 *   tasks_retries_total{attempt}        Counter
 *   dedup_hits_total                    Counter
 *   queue_depth                         Gauge
 *   dlq_depth                           Gauge
 *   workers_active                      Gauge
 *   workers_idle                        Gauge
 * </pre>
 *
 * Histograms (tasks_duration_seconds) are in {@link TaskTimer}.
 *
 * <p>Callers supply their own {@link MeterRegistry}; typically the
 * Prometheus registry from {@code io.micrometer:micrometer-registry-prometheus}.
 * A {@link SimpleMeterRegistry} is used as a safe default.
 */
public final class QueueMetrics {

    private final MeterRegistry registry;

    // --- Counters ---
    private final Counter enqueuedTotal;
    private final Counter completedSuccess;
    private final Counter completedFailed;
    private final Counter completedDlq;
    private final Counter retriesTotal;
    private final Counter dedupHitsTotal;

    // --- Gauges (backed by supplier lambdas, no field needed) ---

    public QueueMetrics(MeterRegistry registry) {
        this.registry = registry;

        this.enqueuedTotal  = Counter.builder("tasks_enqueued_total")
                .description("Total tasks enqueued")
                .register(registry);

        this.completedSuccess = Counter.builder("tasks_completed_total")
                .tag("result", "success")
                .description("Tasks completed successfully")
                .register(registry);

        this.completedFailed = Counter.builder("tasks_completed_total")
                .tag("result", "failed")
                .description("Tasks that failed all retry attempts")
                .register(registry);

        this.completedDlq = Counter.builder("tasks_completed_total")
                .tag("result", "dlq")
                .description("Tasks moved to dead-letter queue")
                .register(registry);

        this.retriesTotal = Counter.builder("tasks_retries_total")
                .description("Total retry events")
                .register(registry);

        this.dedupHitsTotal = Counter.builder("dedup_hits_total")
                .description("Enqueue() calls rejected as duplicate idempotency key")
                .register(registry);
    }

    /**
     * Register queue-depth gauges backed by a live {@link QueueStats} supplier.
     * Call once after the queue is started.
     */
    public void bindGauges(java.util.function.Supplier<QueueStats> statsSupplier) {
        Gauge.builder("queue_depth", statsSupplier, s -> s.get().heapSize())
                .description("Current tasks in priority heap")
                .register(registry);

        Gauge.builder("dlq_depth", statsSupplier, s -> s.get().dlqSize())
                .description("Current tasks in dead-letter queue")
                .register(registry);

        Gauge.builder("workers_active", statsSupplier, s -> s.get().activeWorkers())
                .description("Workers currently executing a task")
                .register(registry);

        Gauge.builder("workers_idle", statsSupplier, s -> s.get().idleWorkers())
                .description("Workers waiting for work")
                .register(registry);
    }

    // --- Increment helpers called by RetryManager and enqueue() ---

    public void recordEnqueued()       { enqueuedTotal.increment(); }
    public void recordSuccess()        { completedSuccess.increment(); }
    public void recordFailed()         { completedFailed.increment(); }
    public void recordDlq()            { completedDlq.increment(); }
    public void recordRetry()          { retriesTotal.increment(); }
    public void recordDedupHit()       { dedupHitsTotal.increment(); }

    public MeterRegistry getRegistry() { return registry; }

    /** Convenience factory using an in-memory registry (useful for tests). */
    public static QueueMetrics inMemory() {
        return new QueueMetrics(new SimpleMeterRegistry());
    }
}
