package com.taskq.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Records handler execution duration per priority band via Micrometer
 * {@link Timer}, which exposes p50/p95/p99 percentiles for Prometheus.
 *
 * <p>One Timer is created per priority band on first use and cached —
 * creating a new Timer per task would register a new meter each time,
 * filling the registry with duplicate meters.
 *
 * <p>Priority is binned into three bands to keep label cardinality low:
 * <pre>
 *   high   — priority >= 8
 *   medium — priority >= 4
 *   low    — priority <  4
 * </pre>
 *
 * Usage:
 * <pre>
 *   long start = taskTimer.start();
 *   try {
 *       task.getHandler().handle(token, payload);
 *       taskTimer.recordSuccess(start, task.getPriority());
 *   } catch (Exception e) {
 *       taskTimer.recordFailure(start, task.getPriority());
 *       throw e;
 *   }
 * </pre>
 */
public final class TaskTimer {

    private static final String METRIC_NAME = "tasks_duration_seconds";

    private final MeterRegistry registry;
    private final ConcurrentHashMap<String, Timer> timers = new ConcurrentHashMap<>();

    public TaskTimer(MeterRegistry registry) {
        this.registry = registry;
    }

    /** Return current nanosecond timestamp for use as a start marker. */
    public long start() {
        return System.nanoTime();
    }

    /** Record a successful handler execution. */
    public void recordSuccess(long startNanos, int priority) {
        record(startNanos, priority, "success");
    }

    /** Record a failed handler execution (retried or sent to DLQ). */
    public void recordFailure(long startNanos, int priority) {
        record(startNanos, priority, "failure");
    }

    private void record(long startNanos, int priority, String outcome) {
        String band = priorityBand(priority);
        Timer timer = timers.computeIfAbsent(band + ":" + outcome, key ->
                Timer.builder(METRIC_NAME)
                        .tag("priority", band)
                        .tag("outcome", outcome)
                        .description("Handler execution time")
                        .publishPercentiles(0.5, 0.95, 0.99)
                        .register(registry)
        );
        long elapsedNanos = System.nanoTime() - startNanos;
        timer.record(Duration.ofNanos(elapsedNanos));
    }

    private static String priorityBand(int priority) {
        if (priority >= 8) return "high";
        if (priority >= 4) return "medium";
        return "low";
    }
}
