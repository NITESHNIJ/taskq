package com.taskq.admin.handlers;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.taskq.core.DeadLetterQueue;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.Map;

/** GET /admin/dlq?offset=0&limit=50 — paginated DLQ entries with failure metadata. */
public final class DLQListHandler<T> extends HttpServlet {

    private final DeadLetterQueue<T> dlq;
    private final ObjectMapper mapper;

    public DLQListHandler(DeadLetterQueue<T> dlq, ObjectMapper mapper) {
        this.dlq    = dlq;
        this.mapper = mapper;
    }

    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse res) throws IOException {
        int offset = intParam(req, "offset", 0);
        int limit  = intParam(req, "limit",  50);

        List<DeadLetterQueue.Entry<T>> page = dlq.list(offset, limit);

        res.setContentType("application/json");
        res.setStatus(HttpServletResponse.SC_OK);
        mapper.writeValue(res.getWriter(), Map.of(
                "offset",  offset,
                "limit",   limit,
                "total",   dlq.size(),
                "entries", page
        ));
    }

    private int intParam(HttpServletRequest req, String name, int def) {
        String v = req.getParameter(name);
        if (v == null) return def;
        try { return Integer.parseInt(v); }
        catch (NumberFormatException e) { return def; }
    }
}
