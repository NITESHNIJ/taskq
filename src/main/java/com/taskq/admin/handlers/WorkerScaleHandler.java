package com.taskq.admin.handlers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskq.core.WorkerPool;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;

/**
 * PUT /admin/workers — dynamically resize the worker pool.
 *
 * <p>Request body: {@code {"count": N}}
 * Response:        {@code {"previousCount": old, "newCount": N}}
 *
 * <p>Scale-up: {@code N - current} new worker threads started immediately.
 * Scale-down: {@code current - N} POISON_PILLs sent to the work queue;
 * each excess worker exits after finishing its current task.
 */
public final class WorkerScaleHandler<T> extends HttpServlet {

    private final WorkerPool<T> workerPool;
    private final ObjectMapper  mapper;

    public WorkerScaleHandler(WorkerPool<T> workerPool, ObjectMapper mapper) {
        this.workerPool = workerPool;
        this.mapper     = mapper;
    }

    @Override
    protected void doPut(HttpServletRequest req, HttpServletResponse res) throws IOException {
        Map<?, ?> body;
        try {
            body = mapper.readValue(req.getInputStream(), Map.class);
        } catch (Exception e) {
            res.sendError(400, "Invalid JSON body");
            return;
        }

        Object countObj = body.get("count");
        if (!(countObj instanceof Number)) {
            res.sendError(400, "Body must contain integer field 'count'");
            return;
        }

        int newCount = ((Number) countObj).intValue();
        if (newCount < 1) {
            res.sendError(400, "count must be >= 1");
            return;
        }

        int prev = workerPool.setWorkerCount(newCount);

        res.setContentType("application/json");
        res.setStatus(HttpServletResponse.SC_OK);
        mapper.writeValue(res.getWriter(), Map.of(
                "previousCount", prev,
                "newCount",      newCount
        ));
    }
}
