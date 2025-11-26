# taskq

An in-process task queue for Java — priority scheduling, exponential backoff
retry, dead-letter queue, idempotency, pluggable persistence backends, and a
live admin HTTP panel, all in a single Maven dependency.

---

## Quick Start

```java
// 1. Build the queue
TaskQueue<EmailPayload> queue = TaskQueue.<EmailPayload>builder()
        .workerCount(8)
        .build();
queue.start();

// 2. Define a task
Task<EmailPayload> task = Task.<EmailPayload>builder(EmailPayload.class)
        .priority(9)                              // higher = sooner
        .idempotencyKey("welcome-" + userId)     // deduplicated for 24h
        .payload(new EmailPayload(to, subject, body))
        .handler((ctx, email) -> {
            if (ctx.isCancelled()) return;        // cooperative cancel
            smtp.send(email);
        })
        .retryPolicy(RetryPolicy.builder()
                .maxAttempts(5)
                .baseDelay(Duration.ofSeconds(2))
                .multiplier(2.0)
                .jitterFraction(0.1)
                .build())
        .build();

// 3. Enqueue
queue.enqueue(task);

// 4. Shutdown (drains in-flight tasks)
queue.close(10_000);
```

---

## Features

| Feature                    | Details                                                         |
|----------------------------|-----------------------------------------------------------------|
| **Priority scheduling**    | Max-heap; integer priority 0–10; FIFO within same priority      |
| **Exponential backoff**    | `min(base × multiplierᵃᵗᵗᵉᵐᵖᵗ, maxDelay)` with additive jitter  |
| **Dead-letter queue**      | Bounded FIFO; oldest evicted when full; replay via admin API    |
| **Idempotency**            | `ConcurrentHashMap` dedup store; configurable TTL               |
| **Non-retryable errors**   | `throw new NonRetryableException(…)` → immediate DLQ           |
| **Per-task timeout**       | Watcher thread + `CancellationToken`; configurable per task     |
| **Graceful shutdown**      | `CountDownLatch` drain; workers complete in-flight tasks        |
| **Backpressure**           | Full work queue → task returned to heap; zero loss, no blocking |
| **Dynamic scaling**        | `PUT /admin/workers {"count":N}` scales pool up or down live    |
| **Pluggable backends**     | `H2Backend` (embedded SQL), `RedisBackend` (Lettuce)            |
| **Crash recovery**         | `BackendRecovery` re-hydrates heap from `listPending()` on start|
| **Metrics**                | Micrometer counters + Timer histograms (p50/p95/p99)            |
| **Admin HTTP panel**       | Embedded Jetty; stats, DLQ management, pause/resume             |

---

## Architecture

```
                  enqueue()
                      │
                  ┌───▼──────────────────────────┐
                  │  ThreadSafePriorityTaskHeap   │  ← max-heap (ReentrantLock)
                  └───────────────┬──────────────┘
                                  │ pollReady() every 100ms
                          ┌───────▼───────┐
                          │  Dispatcher   │  ← ScheduledExecutorService
                          └───────┬───────┘
                                  │ offer()
                  ┌───────────────▼──────────────┐
                  │   LinkedBlockingQueue (bounded)│  ← backpressure buffer
                  └───────────────┬──────────────┘
                              poll()
                  ┌─────────────────────────────────┐
                  │  WorkerPool (N daemon threads)   │
                  │  ┌──────────────────────────┐   │
                  │  │  executeTask(task)        │   │
                  │  │  ├─ timeout watcher       │   │
                  │  │  ├─ CancellationToken     │   │
                  │  │  └─► handler.handle(...)  │   │
                  │  └──────────────────────────┘   │
                  └─────────────┬───────────────────┘
                                │
                     ┌──────────▼──────────┐
                     │    RetryManager      │
                     │  success → delete    │
                     │  failure → backoff   │──► heap (via RetryScheduler)
                     │  exhausted → DLQ     │
                     └─────────────────────┘
```

---

## API Reference

### `TaskQueue<T>`

| Method | Description |
|--------|-------------|
| `enqueue(Task<T>)` | Push task to heap. Throws `QueueClosedException` or `DuplicateTaskException`. |
| `close(drainTimeoutMs)` | Graceful shutdown — drains workers within the timeout. |
| `stats()` | Returns `QueueStats` (heapSize, dlqSize, activeWorkers, …). |
| `replayDLQ(id, handler)` | Move one DLQ entry back to the heap. |
| `replayAllDLQ(handler)` | Move all DLQ entries back to the heap. |
| `deadLetterQueue()` | Direct access to the `DeadLetterQueue`. |

### `Task.builder(Class<T>)`

| Field | Default | Notes |
|-------|---------|-------|
| `priority` | 5 | 0 = lowest, 10 = highest |
| `idempotencyKey` | none | `null` disables deduplication |
| `retryPolicy` | `RetryPolicy.DEFAULT` | 5 attempts, 2× backoff, 1s base |
| `timeoutMillis` | 30,000 | 0 = no timeout |

### `RetryPolicy.builder()`

| Field | Default | Notes |
|-------|---------|-------|
| `maxAttempts` | 5 | Including the first attempt |
| `baseDelay` | 1s | Delay after first failure |
| `maxDelay` | 5 min | Backoff ceiling |
| `multiplier` | 2.0 | Exponential growth factor |
| `jitterFraction` | 0.1 | Additive ± fraction of baseDelay |

### Admin HTTP Endpoints

| Method | Path | Action |
|--------|------|--------|
| GET  | `/admin/stats` | Queue statistics JSON |
| GET  | `/admin/dlq?offset=0&limit=50` | Paginated DLQ entries |
| POST | `/admin/dlq/{id}/replay` | Replay one DLQ entry |
| POST | `/admin/dlq/replay-all` | Replay all DLQ entries |
| DELETE | `/admin/dlq/{id}` | Remove DLQ entry |
| POST | `/admin/pause` | Pause dispatcher |
| POST | `/admin/resume` | Resume dispatcher |
| PUT  | `/admin/workers` body `{"count":N}` | Resize worker pool |

---

## Backends

### In-memory (default)

No configuration needed. State is lost on restart.

### H2 (embedded SQL)

```java
TaskQueue<T> queue = TaskQueue.<T>builder()
        .backend(new H2Backend<>("./taskq-data", objectMapper, MyPayload.class))
        .build();
```

Stores tasks in `./taskq-data.mv.db`. On restart, `BackendRecovery` re-hydrates
the heap from all rows with status `pending`.

### Redis (multi-instance)

```java
RedisClient redisClient = RedisClient.create("redis://localhost:6379");
TaskQueue<T> queue = TaskQueue.<T>builder()
        .backend(new RedisBackend<>(redisClient.connect().sync(), objectMapper, MyPayload.class))
        .build();
```

Key layout: `taskq:task:{id}` (HASH), `taskq:pending` (SET), `taskq:dlq:{id}` (HASH).

---

## Non-Retryable Errors

Throw `NonRetryableException` (or any cause-chain exception that wraps one) to
bypass backoff and route the task directly to the DLQ:

```java
.handler((ctx, payload) -> {
    if (payload.userId() == null) {
        throw new NonRetryableException("userId must not be null");
    }
    // … normal processing
})
```

---

## Metrics

Register a Micrometer `MeterRegistry` to export metrics to Prometheus, Datadog, etc.:

```java
MeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
TaskQueue<T> queue = TaskQueue.<T>builder()
        .meterRegistry(registry)
        .build();
```

Available metrics:
- `taskq_tasks_enqueued_total`
- `taskq_tasks_completed_total{result=success|failed|dlq}`
- `taskq_tasks_retries_total`
- `taskq_dedup_hits_total`
- `taskq_queue_depth` (gauge)
- `taskq_dlq_depth` (gauge)
- `taskq_workers_active` / `taskq_workers_idle` (gauges)
- `taskq_task_duration_seconds{priority=high|medium|low,outcome=success|failure}` (histogram p50/p95/p99)

---

## Performance

See [docs/BENCHMARKS.md](docs/BENCHMARKS.md) for full results.

| Scenario | Result |
|----------|--------|
| Throughput at 8 workers | ~59,000 tasks/sec (100µs tasks) |
| Priority accuracy | 100% with single worker |
| Jitter spike reduction | 88% with jitterFraction=0.5 |
| Backpressure zero-loss | Confirmed — 10k tasks, 0 lost |

---

## Building

```bash
mvn clean package -DskipTests
mvn test
```

Requires Java 17+.
