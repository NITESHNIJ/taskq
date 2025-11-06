package com.taskq.admin.handlers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskq.core.Dispatcher;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Handles pause/resume of task dispatch:
 * <pre>
 *   POST /admin/pause   — stop the Dispatcher from forwarding tasks to workers
 *   POST /admin/resume  — restart dispatch
 * </pre>
 *
 * Pause does NOT stop in-flight tasks — workers finish their current task
 * normally. It only prevents new tasks from leaving the heap.
 *
 * Implemented by toggling an {@link AtomicBoolean} that the Dispatcher
 * checks on each 100ms tick (via {@link Dispatcher#setPaused(boolean)}).
 */
public final class PauseResumeHandler<T> extends HttpServlet {

    private final Dispatcher<T>  dispatcher;
    private final boolean        shouldPause;
    private final ObjectMapper   mapper;

    public PauseResumeHandler(Dispatcher<T> dispatcher, boolean shouldPause, ObjectMapper mapper) {
        this.dispatcher  = dispatcher;
        this.shouldPause = shouldPause;
        this.mapper      = mapper;
    }

    @Override
    protected void doPost(HttpServletRequest req, HttpServletResponse res) throws IOException {
        dispatcher.setPaused(shouldPause);
        String state = shouldPause ? "paused" : "running";
        res.setContentType("application/json");
        res.setStatus(HttpServletResponse.SC_OK);
        mapper.writeValue(res.getWriter(), Map.of("status", state));
    }
}
