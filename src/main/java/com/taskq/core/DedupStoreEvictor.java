package com.taskq.core;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Background thread that sweeps expired idempotency keys from an
 * {@link InMemoryDedupStore} on a fixed schedule (default: every 60 s).
 *
 * <p>Without eviction the store grows unboundedly for long-lived queues.
 * The sweep is cheap — a single {@code removeIf} pass over the
 * {@link java.util.concurrent.ConcurrentHashMap} — and runs infrequently
 * enough to have negligible CPU impact.
 *
 * <p>The evictor is started by {@link TaskQueue#start()} and stopped by
 * {@link TaskQueue#close(long)}.
 */
public final class DedupStoreEvictor {

    private static final Logger log = LoggerFactory.getLogger(DedupStoreEvictor.class);

    private final InMemoryDedupStore store;
    private final long intervalSeconds;
    private final ScheduledExecutorService scheduler;

    public DedupStoreEvictor(InMemoryDedupStore store) {
        this(store, 60L);
    }

    public DedupStoreEvictor(InMemoryDedupStore store, long intervalSeconds) {
        this.store           = store;
        this.intervalSeconds = intervalSeconds;
        this.scheduler       = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "taskq-dedup-evictor");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleWithFixedDelay(
                this::sweep,
                intervalSeconds,
                intervalSeconds,
                TimeUnit.SECONDS
        );
        log.info("DedupStoreEvictor started (interval={}s)", intervalSeconds);
    }

    public void stop() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("DedupStoreEvictor stopped");
    }

    private void sweep() {
        try {
            int evicted = store.evictExpired();
            if (evicted > 0) {
                log.debug("DedupStore sweep: evicted {} expired keys, remaining={}",
                        evicted, store.size());
            }
        } catch (Exception e) {
            log.error("DedupStore eviction sweep failed", e);
        }
    }
}
