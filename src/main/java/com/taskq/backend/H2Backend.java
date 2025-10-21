package com.taskq.backend;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.taskq.core.DeadLetterQueue;
import com.taskq.core.HandlerFunc;
import com.taskq.core.RetryPolicy;
import com.taskq.core.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Crash-safe persistence backend using H2 embedded database (pure-Java,
 * no external daemon — the Java equivalent of BoltDB).
 *
 * <p>Schema:
 * <pre>
 *   tasks (
 *     id           VARCHAR PRIMARY KEY,
 *     priority     INT,
 *     payload_json TEXT,           -- Jackson-serialised T
 *     attempts     INT,
 *     last_error   TEXT,
 *     enqueued_at  BIGINT,         -- epoch millis
 *     next_run_at  BIGINT,
 *     retry_json   TEXT            -- Jackson-serialised RetryPolicy fields
 *   )
 *   dlq (
 *     task_id          VARCHAR PRIMARY KEY,
 *     idempotency_key  VARCHAR,
 *     priority         INT,
 *     payload_json     TEXT,
 *     failure_reason   TEXT,
 *     attempts_made    INT,
 *     failed_at        BIGINT
 *   )
 * </pre>
 *
 * <p>H2 in embedded mode serialises all write transactions — concurrent reads
 * are allowed. The write path in taskq (save/delete per task completion) is
 * naturally low-frequency relative to task execution, so single-writer
 * throughput is not a bottleneck in practice.
 *
 * <p><strong>Limitation</strong>: because {@link HandlerFunc} is a functional
 * interface (not serialisable), the handler is NOT persisted. On recovery,
 * the caller must re-register handlers with the queue after startup. The task
 * payload ({@code T}) must be Jackson-serialisable.
 */
public final class H2Backend<T> implements Backend<T> {

    private static final Logger log = LoggerFactory.getLogger(H2Backend.class);

    private static final String DDL_TASKS = """
            CREATE TABLE IF NOT EXISTS tasks (
                id           VARCHAR(255) PRIMARY KEY,
                priority     INT NOT NULL,
                payload_json TEXT NOT NULL,
                attempts     INT NOT NULL DEFAULT 0,
                last_error   TEXT,
                enqueued_at  BIGINT NOT NULL,
                next_run_at  BIGINT NOT NULL,
                retry_json   TEXT NOT NULL
            )
            """;

    private static final String DDL_DLQ = """
            CREATE TABLE IF NOT EXISTS dlq (
                task_id         VARCHAR(255) PRIMARY KEY,
                idempotency_key VARCHAR(255),
                priority        INT NOT NULL,
                payload_json    TEXT NOT NULL,
                failure_reason  TEXT,
                attempts_made   INT NOT NULL,
                failed_at       BIGINT NOT NULL
            )
            """;

    private final Connection conn;
    private final ObjectMapper mapper;
    private final Class<T> payloadType;

    public H2Backend(String dbPath, Class<T> payloadType) throws SQLException {
        this.payloadType = payloadType;
        this.mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .build();

        String url = "jdbc:h2:" + dbPath + ";AUTO_SERVER=FALSE";
        this.conn = DriverManager.getConnection(url, "taskq", "");
        this.conn.setAutoCommit(true);

        try (Statement st = conn.createStatement()) {
            st.execute(DDL_TASKS);
            st.execute(DDL_DLQ);
        }
        log.info("H2Backend initialised at {}", dbPath);
    }

    @Override
    public void save(Task<T> task) {
        String sql = """
                MERGE INTO tasks (id, priority, payload_json, attempts, last_error,
                                  enqueued_at, next_run_at, retry_json)
                KEY (id) VALUES (?,?,?,?,?,?,?,?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, task.getId());
            ps.setInt   (2, task.getPriority());
            ps.setString(3, mapper.writeValueAsString(task.getPayload()));
            ps.setInt   (4, task.getAttempts());
            ps.setString(5, task.getLastError());
            ps.setLong  (6, task.getEnqueuedAt().toEpochMilli());
            ps.setLong  (7, task.getNextRunAt().toEpochMilli());
            ps.setString(8, retryPolicyToJson(task.getRetryPolicy()));
            ps.executeUpdate();
        } catch (Exception e) {
            log.error("H2Backend.save failed for task {}", task.getId(), e);
        }
    }

    @Override
    public Task<T> load(String id) {
        String sql = "SELECT * FROM tasks WHERE id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, id);
            ResultSet rs = ps.executeQuery();
            if (rs.next()) return rowToTask(rs);
        } catch (Exception e) {
            log.error("H2Backend.load failed for id {}", id, e);
        }
        return null;
    }

    @Override
    public void delete(String id) {
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM tasks WHERE id = ?")) {
            ps.setString(1, id);
            ps.executeUpdate();
        } catch (SQLException e) {
            log.error("H2Backend.delete failed for id {}", id, e);
        }
    }

    @Override
    public List<Task<T>> listPending() {
        List<Task<T>> result = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs  = st.executeQuery("SELECT * FROM tasks")) {
            while (rs.next()) {
                Task<T> t = rowToTask(rs);
                if (t != null) result.add(t);
            }
        } catch (Exception e) {
            log.error("H2Backend.listPending failed", e);
        }
        return result;
    }

    @Override
    public void saveDLQ(DeadLetterQueue.Entry<T> entry) {
        String sql = """
                MERGE INTO dlq (task_id, idempotency_key, priority, payload_json,
                                failure_reason, attempts_made, failed_at)
                KEY (task_id) VALUES (?,?,?,?,?,?,?)
                """;
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, entry.taskId());
            ps.setString(2, entry.idempotencyKey());
            ps.setInt   (3, entry.priority());
            ps.setString(4, mapper.writeValueAsString(entry.payload()));
            ps.setString(5, entry.failureReason());
            ps.setInt   (6, entry.attemptsMade());
            ps.setLong  (7, entry.failedAt().toEpochMilli());
            ps.executeUpdate();
        } catch (Exception e) {
            log.error("H2Backend.saveDLQ failed for task {}", entry.taskId(), e);
        }
    }

    @Override
    public List<DeadLetterQueue.Entry<T>> listDLQ() {
        List<DeadLetterQueue.Entry<T>> result = new ArrayList<>();
        try (Statement st = conn.createStatement();
             ResultSet rs  = st.executeQuery("SELECT * FROM dlq ORDER BY failed_at ASC")) {
            while (rs.next()) {
                T payload = mapper.readValue(rs.getString("payload_json"), payloadType);
                result.add(new DeadLetterQueue.Entry<>(
                        rs.getString("task_id"),
                        rs.getString("idempotency_key"),
                        rs.getInt   ("priority"),
                        payload,
                        rs.getString("failure_reason"),
                        rs.getInt   ("attempts_made"),
                        Instant.ofEpochMilli(rs.getLong("failed_at"))
                ));
            }
        } catch (Exception e) {
            log.error("H2Backend.listDLQ failed", e);
        }
        return result;
    }

    @Override
    public boolean deleteDLQ(String taskId) {
        try (PreparedStatement ps = conn.prepareStatement("DELETE FROM dlq WHERE task_id = ?")) {
            ps.setString(1, taskId);
            return ps.executeUpdate() > 0;
        } catch (SQLException e) {
            log.error("H2Backend.deleteDLQ failed for task {}", taskId, e);
            return false;
        }
    }

    @Override
    public void close() {
        try {
            if (!conn.isClosed()) conn.close();
            log.info("H2Backend closed");
        } catch (SQLException e) {
            log.error("H2Backend close error", e);
        }
    }

    // -----------------------------------------------------------------------

    private Task<T> rowToTask(ResultSet rs) throws Exception {
        T payload = mapper.readValue(rs.getString("payload_json"), payloadType);
        RetryPolicy policy = jsonToRetryPolicy(rs.getString("retry_json"));

        Task<T> task = Task.<T>builder(null)
                .id       (rs.getString("id"))
                .priority (rs.getInt   ("priority"))
                .payload  (payload)
                .handler  ((ctx, p) -> {}) // handler not persisted — re-registered by caller
                .retryPolicy(policy)
                .build();

        // restore mutable runtime state via reflection-free setters
        for (int i = 0; i < rs.getInt("attempts"); i++) task.incrementAttempts();
        task.setLastError  (rs.getString("last_error"));
        task.setNextRunAt  (Instant.ofEpochMilli(rs.getLong("next_run_at")));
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
                .baseDelay     (java.time.Duration.ofMillis(((Number) m.get("baseDelayMs")).longValue()))
                .maxDelay      (java.time.Duration.ofMillis(((Number) m.get("maxDelayMs")).longValue()))
                .multiplier    (((Number) m.get("multiplier")).doubleValue())
                .jitterFraction(((Number) m.get("jitterFraction")).doubleValue())
                .build();
    }
}
