# taskq — Design Document

## 1. Queue Lifecycle

```
                         ┌──────────────────────────────────────┐
                         │           TaskQueue<T>               │
                         │                                      │
  enqueue(task) ────────▶│  PriorityTaskHeap (max-heap)         │
                         │  [P=10] EmailTask                    │
                         │  [P=5 ] WebhookTask                  │
                         │  [P=1 ] AnalyticsTask                │
                         │         │                            │
                         │    Dispatcher (100ms poll)           │
                         │    moves ready tasks to workQueue    │
                         │         │                            │
                         │  ┌──────┴──────────────────┐         │
                         │  │  LinkedBlockingQueue     │         │
                         │  │  (bounded: workers * 2) │         │
                         │  └──────┬──────────────────┘         │
                         │         │ take()                     │
                         │  ┌──────┼──────────────┐             │
                         │  [W1]  [W2]  ...  [WN]  │             │
                         │  Worker threads          │             │
                         └──────────────────────────┴───────────┘
```

## 2. Task State Machine

```
              enqueue()
                  │
                  ▼
           ┌─────────────┐
           │   PENDING   │◀─────────────────── replayDLQ()
           └──────┬──────┘
                  │ dispatcher picks up (nextRunAt <= now)
                  ▼
           ┌─────────────┐
           │  IN-FLIGHT  │
           └──────┬──────┘
          ┌───────┴───────────┐
          │                   │
          ▼                   ▼
   ┌─────────────┐    ┌──────────────────┐
   │   SUCCESS   │    │     FAILED       │
   └─────────────┘    └────────┬─────────┘
                               │
                   ┌───────────┴──────────┐
                   │                      │
             attempts <              attempts >=
             maxAttempts             maxAttempts
             or NonRetryable            │
                   │                    ▼
                   ▼             ┌─────────────┐
            ┌──────────┐        │     DLQ      │
            │  PENDING │        └─────────────┘
            │ (delayed)│
            └──────────┘
```

## 3. Retry State Machine

```
  handler throws
        │
        ▼
  NonRetryableException? ──yes──▶ move to DLQ immediately
        │ no
        ▼
  attempts >= maxAttempts? ──yes──▶ move to DLQ
        │ no
        ▼
  compute backoff:
    delay = min(baseDelay * multiplier^attempt, maxDelay)
    jitter = ThreadLocalRandom * baseDelay * jitterFraction
    nextRunAt = now + delay + jitter
        │
        ▼
  task.setNextRunAt(nextRunAt)
  re-push to heap with same priority
        │
        ▼
  dispatcher re-dispatches when nextRunAt <= now
```

## 4. Worker Lifecycle

Each worker thread runs:

```
while (!shutdown) {
    task = workQueue.poll(100ms)
    if (task == null) continue
    if (task == POISON_PILL) break        // scale-down signal
    token = new CancellationToken()
    future = executor.submit(() -> task.handler(token, payload))
    try {
        future.get(task.timeoutMillis, MILLISECONDS)
        backend.delete(task.id)
    } catch (TimeoutException) {
        token.cancel(); future.cancel(true)
        retryManager.onFailure(task, new TaskTimeoutException())
    } catch (ExecutionException e) {
        retryManager.onFailure(task, e.getCause())
    }
}
```

## 5. Shutdown Sequence

```
queue.close(drainTimeoutMs)
  1. closing.set(true)          — Enqueue() returns QueueClosedException
  2. dispatcher stops pulling   — no new tasks enter workQueue
  3. workers finish in-flight tasks (each respects its own timeout)
  4. if drain timeout expires:
       - all CancellationTokens cancelled
       - interrupted tasks re-enqueued if attempts < maxAttempts
  5. backend.flush()            — H2/Redis persist remaining state
  6. scheduledExecutors shut down
```

## 6. Backpressure

The work queue is bounded to `workerCount * 2`. When full, the dispatcher
backs off and leaves tasks in the heap. This prevents OOM when ingestion
rate exceeds throughput — tasks accumulate in the heap (heap is bounded
only by JVM heap memory) rather than unboundedly in the work queue.

## 7. Amdahl's Law Analysis

The serial fraction in this queue is time spent under the heap lock
(`ReentrantLock` in `PriorityTaskHeap`). Every enqueue/dequeue acquires
the lock. For a task that takes 1ms to execute and a lock hold of 10µs:

```
S (serial fraction) = 10µs / 1ms = 0.01
Theoretical max speedup = 1 / (0.01 + 0.99/N)

N=1:   1.00x
N=2:   1.96x
N=4:   3.77x
N=8:   6.89x
N=16: 11.19x
N=32: 15.84x
N=64: 19.75x   ← diminishing returns above 16
```

Benchmark suite in `benchmarks/` measures this empirically.
