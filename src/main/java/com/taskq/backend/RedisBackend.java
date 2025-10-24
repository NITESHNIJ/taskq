package com.taskq.backend;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.taskq.core.DeadLetterQueue;
import com.taskq.core.RetryPolicy;
import com.taskq.core.Task;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.sync.RedisCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Redis-backed persistence — enables multi-instance task queues where
 * multiple JVM nodes share the same Redis instance.
 *
 * <p>Key layout:
 * <pre>
 *   taskq:task:{id}          HASH — task fields (priority, payload_json, etc.)
 *   taskq:pending            SET  — task IDs currently in the pending/retry state
 *   taskq:dlq:{taskId}       HASH — DLQ entry fields
 *   taskq:dlq:ids            LIST — ordered DLQ task IDs (oldest first)
 * </pre>
 *
 * <p>Uses Lettuce sync API. All operations are single-key commands that
 * complete in O(1) RTT. {@link #listPending()} iterates the pending SET
 * and issues one HGETALL per task — acceptable for crash recovery
 * (infrequent) but not on the hot task-execution path.
 *
 * <p><strong>Note on HandlerFunc</strong>: handlers are not stored in Redis.
 * The caller must re-register handlers after startup (same constraint as H2Backend).
 */
public final class RedisBackend<T> implements Backend<T> {

    private static final Logger log = LoggerFactory.getLogger(RedisBackend.class);

    private static final String PREFIX      = "taskq:";
    private static final String PENDING_SET = PREFIX + "pending";
    private static final String DLQ_LIST    = PREFIX + "dlq:ids";

    private final RedisClient client;
    private final StatefulRedisConnection<String, String> connection;
    private final RedisCommands<String, String> redis;
    private final ObjectMapper mapper;
    private final Class<T> payloadType;

    public RedisBackend(String redisUri, Class<T> payloadType) {
        this.payloadType = payloadType;
        this.mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .build();

        this.client     = RedisClient.create(RedisURI.create(redisUri));
        this.connection = client.connect();
        this.redis      = connection.sync();
        log.info("RedisBackend connected to {}", redisUri);
    }

    @Override
    public void save(Task<T> task) {
        String key = taskKey(task.getId());
        try {
            redis.hset(key, Map.of(
                    "id",            task.getId(),
                    "priority",      String.valueOf(task.getPriority()),
                    "payload_json",  mapper.writeValueAsString(task.getPayload()),
                    "attempts",      String.valueOf(task.getAttempts()),
                    "last_error",    task.getLastError() != null ? task.getLastError() : "",
                    "enqueued_at",   String.valueOf(task.getEnqueuedAt().toEpochMilli()),
                    "next_run_at",   String.valueOf(task.getNextRunAt().toEpochMilli()),
                    "retry_json",    retryPolicyToJson(task.getRetryPolicy())
            ));
            redis.sadd(PENDING_SET, task.getId());
        } catch (Exception e) {
            log.error("RedisBackend.save failed for task {}", task.getId(), e);
        }
    }

    @Override
    public Task<T> load(String id) {
        try {
            Map<String, String> fields = redis.hgetall(taskKey(id));
            if (fields == null || fields.isEmpty()) return null;
            return mapToTask(fields);
        } catch (Exception e) {
            log.error("RedisBackend.load failed for id {}", id, e);
            return null;
        }
    }

    @Override
    public void delete(String id) {
        redis.del(taskKey(id));
        redis.srem(PENDING_SET, id);
    }

    @Override
    public List<Task<T>> listPending() {
        List<Task<T>> result = new ArrayList<>();
        try {
            for (String id : redis.smembers(PENDING_SET)) {
                Task<T> t = load(id);
                if (t != null) result.add(t);
            }
        } catch (Exception e) {
            log.error("RedisBackend.listPending failed", e);
        }
        return result;
    }

    @Override
    public void saveDLQ(DeadLetterQueue.Entry<T> entry) {
        String key = dlqKey(entry.taskId());
        try {
            redis.hset(key, Map.of(
                    "task_id",        entry.taskId(),
                    "idempotency_key", entry.idempotencyKey() != null ? entry.idempotencyKey() : "",
                    "priority",       String.valueOf(entry.priority()),
                    "payload_json",   mapper.writeValueAsString(entry.payload()),
                    "failure_reason", entry.failureReason() != null ? entry.failureReason() : "",
                    "attempts_made",  String.valueOf(entry.attemptsMade()),
                    "failed_at",      String.valueOf(entry.failedAt().toEpochMilli())
            ));
            redis.rpush(DLQ_LIST, entry.taskId());
        } catch (Exception e) {
            log.error("RedisBackend.saveDLQ failed for task {}", entry.taskId(), e);
        }
    }

    @Override
    public List<DeadLetterQueue.Entry<T>> listDLQ() {
        List<DeadLetterQueue.Entry<T>> result = new ArrayList<>();
        try {
            List<String> ids = redis.lrange(DLQ_LIST, 0, -1);
            for (String id : ids) {
                Map<String, String> fields = redis.hgetall(dlqKey(id));
                if (fields == null || fields.isEmpty()) continue;
                T payload = mapper.readValue(fields.get("payload_json"), payloadType);
                result.add(new DeadLetterQueue.Entry<>(
                        fields.get("task_id"),
                        fields.get("idempotency_key"),
                        Integer.parseInt(fields.get("priority")),
                        payload,
                        fields.get("failure_reason"),
                        Integer.parseInt(fields.get("attempts_made")),
                        Instant.ofEpochMilli(Long.parseLong(fields.get("failed_at")))
                ));
            }
        } catch (Exception e) {
            log.error("RedisBackend.listDLQ failed", e);
        }
        return result;
    }

    @Override
    public boolean deleteDLQ(String taskId) {
        long removed = redis.del(dlqKey(taskId));
        redis.lrem(DLQ_LIST, 0, taskId);
        return removed > 0;
    }

    @Override
    public void close() {
        connection.close();
        client.shutdown();
        log.info("RedisBackend closed");
    }

    // -----------------------------------------------------------------------

    private String taskKey(String id)  { return PREFIX + "task:" + id; }
    private String dlqKey(String id)   { return PREFIX + "dlq:"  + id; }

    private Task<T> mapToTask(Map<String, String> f) throws Exception {
        T payload = mapper.readValue(f.get("payload_json"), payloadType);
        RetryPolicy policy = jsonToRetryPolicy(f.get("retry_json"));

        Task<T> task = Task.<T>builder(null)
                .id       (f.get("id"))
                .priority (Integer.parseInt(f.get("priority")))
                .payload  (payload)
                .handler  ((ctx, p) -> {})
                .retryPolicy(policy)
                .build();

        int attempts = Integer.parseInt(f.getOrDefault("attempts", "0"));
        for (int i = 0; i < attempts; i++) task.incrementAttempts();
        task.setLastError(f.get("last_error"));
        task.setNextRunAt(Instant.ofEpochMilli(Long.parseLong(f.get("next_run_at"))));
        return task;
    }

    private String retryPolicyToJson(RetryPolicy p) throws Exception {
        return mapper.writeValueAsString(Map.of(
                "maxAttempts",    p.getMaxAttempts(),
                "baseDelayMs",    p.getBaseDelay().toMillis(),
                "maxDelayMs",     p.getMaxDelay().toMillis(),
                "multiplier",     p.getMultiplier(),
                "jitterFraction", p.getJitterFraction()
        ));
    }

    private RetryPolicy jsonToRetryPolicy(String json) throws Exception {
        Map<String, Object> m = mapper.readValue(json, new TypeReference<>() {});
        return RetryPolicy.builder()
                .maxAttempts   (((Number) m.get("maxAttempts")).intValue())
                .baseDelay     (Duration.ofMillis(((Number) m.get("baseDelayMs")).longValue()))
                .maxDelay      (Duration.ofMillis(((Number) m.get("maxDelayMs")).longValue()))
                .multiplier    (((Number) m.get("multiplier")).doubleValue())
                .jitterFraction(((Number) m.get("jitterFraction")).doubleValue())
                .build();
    }
}
