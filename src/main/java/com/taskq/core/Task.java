package com.taskq.core;

import java.time.Instant;
import java.util.UUID;

/**
 * Generic task wrapper. {@code T} is the typed payload processed by
 * {@link HandlerFunc}. Instances are built via {@link Builder}.
 */
public final class Task<T> {

    private final String id;
    private final String idempotencyKey;
    private final int priority;
    private final T payload;
    private final HandlerFunc<T> handler;
    private final RetryPolicy retryPolicy;
    private final long timeoutMillis;

    // mutable runtime state — accessed only by the queue internals
    private volatile int attempts;
    private volatile String lastError;
    private final Instant enqueuedAt;
    private volatile Instant nextRunAt;

    private Task(Builder<T> b) {
        this.id             = b.id;
        this.idempotencyKey = b.idempotencyKey;
        this.priority       = b.priority;
        this.payload        = b.payload;
        this.handler        = b.handler;
        this.retryPolicy    = b.retryPolicy;
        this.timeoutMillis  = b.timeoutMillis;
        this.enqueuedAt     = Instant.now();
        this.nextRunAt      = this.enqueuedAt;
    }

    public String getId()              { return id; }
    public String getIdempotencyKey()  { return idempotencyKey; }
    public int getPriority()           { return priority; }
    public T getPayload()              { return payload; }
    public HandlerFunc<T> getHandler() { return handler; }
    public RetryPolicy getRetryPolicy(){ return retryPolicy; }
    public long getTimeoutMillis()     { return timeoutMillis; }
    public int getAttempts()           { return attempts; }
    public String getLastError()       { return lastError; }
    public Instant getEnqueuedAt()     { return enqueuedAt; }
    public Instant getNextRunAt()      { return nextRunAt; }

    public void incrementAttempts()         { this.attempts++; }
    public void setLastError(String err)    { this.lastError = err; }
    public void setNextRunAt(Instant t)     { this.nextRunAt = t; }

    public static <T> Builder<T> builder(Class<T> type) { return new Builder<>(); }

    public static final class Builder<T> {
        private String id             = UUID.randomUUID().toString();
        private String idempotencyKey = null;
        private int priority          = 5;
        private T payload;
        private HandlerFunc<T> handler;
        private RetryPolicy retryPolicy = RetryPolicy.DEFAULT;
        private long timeoutMillis      = 30_000L;

        public Builder<T> id(String v)               { this.id = v;              return this; }
        public Builder<T> idempotencyKey(String v)   { this.idempotencyKey = v;  return this; }
        public Builder<T> priority(int v)            { this.priority = v;        return this; }
        public Builder<T> payload(T v)               { this.payload = v;         return this; }
        public Builder<T> handler(HandlerFunc<T> v)  { this.handler = v;         return this; }
        public Builder<T> retryPolicy(RetryPolicy v) { this.retryPolicy = v;     return this; }
        public Builder<T> timeoutMillis(long v)      { this.timeoutMillis = v;   return this; }

        public Task<T> build() {
            if (payload == null) throw new IllegalStateException("payload required");
            if (handler == null) throw new IllegalStateException("handler required");
            return new Task<>(this);
        }
    }
}
