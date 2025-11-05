package com.taskq.admin;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.taskq.admin.handlers.DLQListHandler;
import com.taskq.admin.handlers.StatsHandler;
import com.taskq.core.*;
import com.taskq.metrics.QueueMetrics;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.servlet.ServletHolder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.Supplier;

/**
 * Embedded Jetty HTTP admin panel on {@code /admin/*} (default port 9090).
 *
 * <p>Full endpoint list (design doc section 8.2):
 * <pre>
 *   GET  /admin/stats              — queue depth, worker counts         (commit 39)
 *   GET  /admin/dlq                — paginated DLQ entries              (commit 39)
 *   POST /admin/dlq/:id/replay     — re-enqueue one DLQ task            (commit 40)
 *   POST /admin/dlq/replay-all     — re-enqueue all DLQ tasks           (commit 40)
 *   DELETE /admin/dlq/:id          — permanently delete a DLQ entry     (commit 40)
 *   POST /admin/pause              — pause task dispatch                (commit 40)
 *   POST /admin/resume             — resume task dispatch               (commit 40)
 *   PUT  /admin/workers            — body {count:N} resize worker pool  (commit 41)
 * </pre>
 */
public final class AdminServer<T> {

    private static final Logger log = LoggerFactory.getLogger(AdminServer.class);

    private final Server         server;
    private final ObjectMapper   mapper;
    private final int            port;

    public AdminServer(int port,
                       Supplier<QueueStats> statsSupplier,
                       DeadLetterQueue<T> dlq,
                       QueueMetrics metrics) {

        this.port   = port;
        this.mapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .build();

        server = new Server(port);
        ServletContextHandler ctx = new ServletContextHandler();
        ctx.setContextPath("/");

        ctx.addServlet(new ServletHolder(new StatsHandler(statsSupplier, mapper)), "/admin/stats");
        ctx.addServlet(new ServletHolder(new DLQListHandler<>(dlq, mapper)),       "/admin/dlq");

        server.setHandler(ctx);
    }

    /** Add additional servlets — used by subclasses or tests to extend the panel. */
    public Server getServer() { return server; }

    public void start() throws Exception {
        server.start();
        log.info("AdminServer started on port {}", port);
    }

    public void stop() throws Exception {
        server.stop();
        log.info("AdminServer stopped");
    }
}
