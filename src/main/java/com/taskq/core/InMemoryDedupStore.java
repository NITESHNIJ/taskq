package com.taskq.core;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-process idempotency key store backed by a {@link ConcurrentHashMap}.
 *
 * <p>Each key maps to its expiry {@link Instant}. {@link #register(String)}
 * is atomic: it uses {@code putIfAbsent} so concurrent callers for the same
 * key are serialised correctly — only one thread wins the registration and
 * the rest receive {@code false}.
 *
 * <p>TTL eviction runs on a background goroutine wired in
 * {@link DedupStoreEvictor} (commit 28). This class only tracks the mapping;
 * it does not schedule its own sweeps.
 */
public final class InMemoryDedupStore implements DedupStore {

    /** Default TTL for a registered key — 24 hours. */
    public static final Duration DEFAULT_TTL = Duration.ofHours(24);

    private final ConcurrentHashMap<String, Instant> store = new ConcurrentHashMap<>();
    private final Duration ttl;

    public InMemoryDedupStore() {
        this(DEFAULT_TTL);
    }

    public InMemoryDedupStore(Duration ttl) {
        if (ttl.isNegative() || ttl.isZero())
            throw new IllegalArgumentException("TTL must be positive");
        this.ttl = ttl;
    }

    /**
     * Register {@code key} as active.
     *
     * <p>Uses {@link ConcurrentHashMap#putIfAbsent} for atomic check-and-set.
     * If the key is already present and its expiry is in the future, returns
     * {@code false} (duplicate). If the key is present but expired, it is
     * replaced and {@code true} is returned.
     *
     * @return {@code true} if key was newly registered; {@code false} if duplicate
     */
    @Override
    public boolean register(String key) {
        if (key == null || key.isBlank())
            throw new IllegalArgumentException("idempotency key must not be blank");

        Instant expiry = Instant.now().plus(ttl);
        Instant existing = store.putIfAbsent(key, expiry);

        if (existing == null) {
            return true; // freshly registered
        }

        // key was already present — check if it has expired
        if (Instant.now().isAfter(existing)) {
            // expired: replace atomically
            store.replace(key, existing, expiry);
            return true;
        }

        return false; // active duplicate
    }

    /**
     * Release a key once the task has completed (success or permanent failure).
     * Silently ignored if the key is not present.
     */
    @Override
    public void release(String key) {
        if (key != null) store.remove(key);
    }

    /**
     * Remove all keys that have passed their expiry time.
     * Called by {@link DedupStoreEvictor} on a fixed schedule.
     *
     * @return number of keys evicted
     */
    public int evictExpired() {
        Instant now = Instant.now();
        int[] count = {0};
        store.entrySet().removeIf(e -> {
            if (now.isAfter(e.getValue())) {
                count[0]++;
                return true;
            }
            return false;
        });
        return count[0];
    }

    /** Current number of registered (possibly expired) keys. */
    public int size() { return store.size(); }

    public Duration getTtl() { return ttl; }
}
