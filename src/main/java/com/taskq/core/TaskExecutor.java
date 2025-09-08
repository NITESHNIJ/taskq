package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;

/**
 * Executes a single task on a dedicated {@link ExecutorService} thread,
 * enforcing the per-task timeout via {@link Future#get(long, TimeUnit)}.
 *
 * <p>This isolates the timeout mechanism from the worker thread itself —
 * the worker thread submits to a single-thread executor, blocks on get()
 * for at most {@code task.getTimeoutMillis()} milliseconds, then cancels
 * the future if it exceeded the deadline. The handler thread receives an
 * interrupt and the {@link CancellationToken} is flipped.
 */
public final class TaskExecutor<T> {

    private static final Logger log = LoggerFactory.getLogger(TaskExecutor.class);

    /**
     * Execute the task handler with its configured timeout.
     *
     * @return {@code true} on success, {@code false} on any failure
     *         (caller should invoke the appropriate RetryManager method)
     * @throws NonRetryableException propagated directly so WorkerPool can
     *                               route to DLQ without retry
     * @throws TaskTimeoutException  when per-task timeout fires
     * @throws Exception             any other handler exception
     */
    public void execute(Task<T> task, ExecutorService handlerExecutor)
            throws Exception {

        CancellationToken token = new CancellationToken();

        Future<?> future = handlerExecutor.submit(() -> {
            try {
                task.getHandler().handle(token, task.getPayload());
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        try {
            future.get(task.getTimeoutMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            token.cancel();
            future.cancel(true);
            throw new TaskTimeoutException(task.getTimeoutMillis());
        } catch (CancellationException e) {
            throw new TaskTimeoutException(task.getTimeoutMillis());
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            // unwrap the RuntimeException wrapper added by the lambda
            if (cause instanceof RuntimeException re && re.getCause() != null) {
                cause = re.getCause();
            }
            if (cause instanceof NonRetryableException nre) throw nre;
            if (cause instanceof Exception ex) throw ex;
            throw new RuntimeException(cause);
        }
    }
}
