package com.taskq.backend;

import com.taskq.core.DeadLetterQueue;
import com.taskq.core.Task;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Default in-memory backend — zero dependencies, zero latency.
 *
 * <p>Stores tasks in a {@link ConcurrentHashMap} keyed by task ID.
 * DLQ entries are stored in a separate map. Neither survives process restart;
 * use {@link H2Backend} or {@link RedisBackend} for durability.
 *
 * <p>This is the backend used automatically when no backend is explicitly
 * configured in the {@link com.taskq.core.TaskQueue.Builder}.
 */
public final class InMemoryBackend<T> implements Backend<T> {

    private final ConcurrentHashMap<String, Task<T>>                   tasks  = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, DeadLetterQueue.Entry<T>>  dlq    = new ConcurrentHashMap<>();

    @Override
    public void save(Task<T> task) {
        tasks.put(task.getId(), task);
    }

    @Override
    public Task<T> load(String id) {
        return tasks.get(id);
    }

    @Override
    public void delete(String id) {
        tasks.remove(id);
    }

    @Override
    public List<Task<T>> listPending() {
        return new ArrayList<>(tasks.values());
    }

    @Override
    public void saveDLQ(DeadLetterQueue.Entry<T> entry) {
        dlq.put(entry.taskId(), entry);
    }

    @Override
    public List<DeadLetterQueue.Entry<T>> listDLQ() {
        return new ArrayList<>(dlq.values());
    }

    @Override
    public boolean deleteDLQ(String taskId) {
        return dlq.remove(taskId) != null;
    }

    @Override
    public void close() {
        tasks.clear();
        dlq.clear();
    }

    public int taskCount()  { return tasks.size(); }
    public int dlqCount()   { return dlq.size(); }
}
