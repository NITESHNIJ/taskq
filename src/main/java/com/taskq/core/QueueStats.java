package com.taskq.core;

/**
 * Snapshot of queue runtime counters. Returned by {@link TaskQueue#stats()}.
 */
public record QueueStats(
        int heapSize,
        int dlqSize,
        int activeWorkers,
        int idleWorkers,
        int workQueueSize
) {}
