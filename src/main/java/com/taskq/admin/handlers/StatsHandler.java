package com.taskq.admin.handlers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskq.core.QueueStats;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Map;
import java.util.function.Supplier;

/** GET /admin/stats — queue depth, worker counts, work-queue size. */
public final class StatsHandler extends HttpServlet {

    private final Supplier<QueueStats> statsSupplier;
    private final ObjectMapper mapper;

    public StatsHandler(Supplier<QueueStats> statsSupplier, ObjectMapper mapper) {
        this.statsSupplier = statsSupplier;
        this.mapper        = mapper;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        QueueStats s = statsSupplier.get();
        res.setContentType("application/json");
        res.setStatus(HttpServletResponse.SC_OK);
        mapper.writeValue(res.getWriter(), Map.of(
                "heapSize",      s.heapSize(),
                "dlqSize",       s.dlqSize(),
                "activeWorkers", s.activeWorkers(),
                "idleWorkers",   s.idleWorkers(),
                "workQueueSize", s.workQueueSize()
        ));
    }
}
