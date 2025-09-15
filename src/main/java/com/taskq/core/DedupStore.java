package com.taskq.core;

/**
 * Placeholder interface — full implementation in commit 27 (Phase 3).
 * Kept here so TaskQueue can reference it without a forward dependency.
 */
public interface DedupStore {

    /**
     * Attempt to register {@code key} as active.
     *
     * @return {@code true} if registered successfully (first time seen or TTL expired),
     *         {@code false} if key is already active (duplicate)
     */
    boolean register(String key);

    /** Remove a key once the task has completed (success or permanent failure). */
    void release(String key);
}
