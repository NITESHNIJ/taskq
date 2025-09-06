package com.taskq.core;

/**
 * Placeholder — full implementation in the retry phase (commits 17-21).
 * WorkerPool calls these methods; having them here keeps the project
 * compilable after every commit.
 */
public class RetryManager<T> {

    private final ThreadSafePriorityTaskHeap<T> heap;
    private final DeadLetterQueue<T> dlq;

    public RetryManager(ThreadSafePriorityTaskHeap<T> heap, DeadLetterQueue<T> dlq) {
        this.heap = heap;
        this.dlq  = dlq;
    }

    public void onSuccess(Task<T> task) {
        // backend.delete() wired in full implementation
    }

    public void onFailure(Task<T> task, Throwable cause) {
        RetryPolicy policy = task.getRetryPolicy();
        if (task.getAttempts() >= policy.getMaxAttempts()) {
            dlq.add(task, cause.getMessage());
        } else {
            // re-enqueue immediately; backoff scheduling added in commit 19
            heap.push(task);
        }
    }

    public void onNonRetryableFailure(Task<T> task, NonRetryableException cause) {
        dlq.add(task, cause.getMessage());
    }
}
