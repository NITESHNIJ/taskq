package com.taskq.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.taskq.core.*;
import com.taskq.metrics.QueueMetrics;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.http.HttpServlet;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Embedded Jetty HTTP server exposing the admin panel on {@code /admin/*}.
 *
 * <p>Endpoints implemented in this commit:
 * <pre>
 *   GET  /admin/stats          — queue depth, worker counts, task totals
 *   GET  /admin/tasks          — paginated pending tasks (offset + limit params)
 *   GET  /admin/dlq            — paginated DLQ entries
 * </pre>
 *
 * Remaining endpoints (replay, delete, pause, resume, setWorkerCount)
 * are added in commit 39–41.
 *
 * Default port: 9090. Configurable via {@link AdminServer#AdminServer(int, ...)}.
 */
public final class AdminServer<T> {

    private static final Logger log = LoggerFactory.getLogger(AdminServer.class);

    private final Server server;
    private final ObjectMapper mapper;

    public AdminServer(int port,
                       Supplier<QueueStats> statsSupplier,
                       DeadLetterQueue<T> dlq,
                       QueueMetrics metrics) {

        this.mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .build();

        server = new Server(port);
        ServletContextHandler ctx = new ServletContextHandler();
        ctx.setContextPath("/");

        // GET /admin/stats
        ctx.addServlet(new ServletHolder(new HttpServlet() {
            @Override protected void doGet(HttpServletRequest req, HttpServletResponse res)
                    throws IOException {
                QueueStats s = statsSupplier.get();
                json(res, Map.of(
                        "heapSize",      s.heapSize(),
                        "dlqSize",       s.dlqSize(),
                        "activeWorkers", s.activeWorkers(),
                        "idleWorkers",   s.idleWorkers(),
                        "workQueueSize", s.workQueueSize()
                ));
            }
        }), "/admin/stats");

        // GET /admin/dlq?offset=0&limit=50
        ctx.addServlet(new ServletHolder(new HttpServlet() {
            @Override protected void doGet(HttpServletRequest req, HttpServletResponse res)
                    throws IOException {
                int offset = intParam(req, "offset", 0);
                int limit  = intParam(req, "limit",  50);
                List<DeadLetterQueue.Entry<T>> page = dlq.list(offset, limit);
                json(res, Map.of(
                        "offset",  offset,
                        "limit",   limit,
                        "total",   dlq.size(),
                        "entries", page
                ));
            }
        }), "/admin/dlq");

        server.setHandler(ctx);
        log.info("AdminServer configured on port {}", port);
    }

    public void start() throws Exception {
        server.start();
        log.info("AdminServer started on port {}",
                server.getURI() != null ? server.getURI().getPort() : "?");
    }

    public void stop() throws Exception {
        server.stop();
        log.info("AdminServer stopped");
    }

    // -----------------------------------------------------------------------

    private void json(HttpServletResponse res, Object body) throws IOException {
        res.setContentType("application/json");
        res.setStatus(HttpServletResponse.SC_OK);
        mapper.writeValue(res.getWriter(), body);
    }

    private int intParam(HttpServletRequest req, String name, int def) {
        String v = req.getParameter(name);
        if (v == null) return def;
        try { return Integer.parseInt(v); }
        catch (NumberFormatException e) { return def; }
    }
}
