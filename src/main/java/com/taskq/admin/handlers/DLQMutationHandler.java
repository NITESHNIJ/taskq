package com.taskq.admin.handlers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskq.core.DeadLetterQueue;
import com.taskq.core.HandlerFunc;
import com.taskq.core.TaskQueue;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;

/**
 * Handles DLQ mutation endpoints:
 * <pre>
 *   POST   /admin/dlq/{id}/replay  — re-enqueue one DLQ task
 *   POST   /admin/dlq/replay-all   — re-enqueue all DLQ tasks
 *   DELETE /admin/dlq/{id}         — permanently delete a DLQ entry
 * </pre>
 *
 * Mounted at {@code /admin/dlq/*} and dispatches on method + path suffix.
 */
public final class DLQMutationHandler<T> extends HttpServlet {

    private final TaskQueue<T>       queue;
    private final DeadLetterQueue<T> dlq;
    private final HandlerFunc<T>     replayHandler;
    private final ObjectMapper       mapper;

    /**
     * @param replayHandler the handler used for all replayed tasks.
     *                      In production wire this to a handler registry;
     *                      for simplicity the admin panel uses a single
     *                      shared handler supplied at construction time.
     */
    public DLQMutationHandler(TaskQueue<T> queue,
                               DeadLetterQueue<T> dlq,
                               HandlerFunc<T> replayHandler,
                               ObjectMapper mapper) {
        this.queue         = queue;
        this.dlq           = dlq;
        this.replayHandler = replayHandler;
        this.mapper        = mapper;
    }

    /** DELETE /admin/dlq/{id} */
    @Override
    protected void doDelete(HttpServletRequest req, HttpServletResponse res) throws IOException {
        String id = extractId(req.getPathInfo());
        if (id == null) { res.sendError(400, "Missing task id"); return; }

        boolean removed = dlq.remove(id) != null;
        json(res, removed ? 200 : 404, Map.of("deleted", removed, "id", id));
    }

    /** POST /admin/dlq/{id}/replay  OR  POST /admin/dlq/replay-all */
    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse res) throws IOException {
        String path = req.getPathInfo(); // e.g. /abc123/replay  or  /replay-all

        if (path != null && path.endsWith("/replay-all")) {
            int count = queue.replayAllDLQ(replayHandler);
            json(res, 200, Map.of("replayed", count));
            return;
        }

        // path: /{id}/replay
        String id = extractReplayId(path);
        if (id == null) { res.sendError(400, "Invalid path — expected /{id}/replay"); return; }

        boolean ok = queue.replayDLQ(id, replayHandler);
        json(res, ok ? 200 : 404, Map.of("replayed", ok, "id", id));
    }

    // -----------------------------------------------------------------------

    private String extractId(String pathInfo) {
        if (pathInfo == null || pathInfo.length() < 2) return null;
        return pathInfo.substring(1); // strip leading /
    }

    private String extractReplayId(String pathInfo) {
        if (pathInfo == null) return null;
        // expected: /{id}/replay
        String[] parts = pathInfo.split("/");
        if (parts.length >= 3 && "replay".equals(parts[parts.length - 1])) {
            return parts[parts.length - 2];
        }
        return null;
    }

    private void json(HttpServletResponse res, int status, Object body) throws IOException {
        res.setContentType("application/json");
        res.setStatus(status);
        mapper.writeValue(res.getWriter(), body);
    }
}
