package com.taskq.core;

import java.time.Duration;

/**
 * Immutable retry configuration for a {@link Task}.
 *
 * <p>Delay formula (before jitter):
 * <pre>
 *   delay(attempt) = min(baseDelay × multiplier^(attempt-1), maxDelay)
 * </pre>
 * Jitter adds a uniformly-random value in {@code [0, baseDelay × jitterFraction]}
 * to spread concurrent retries and avoid thundering-herd spikes.
 *
 * <p>Use {@link #DEFAULT} for standard 5-attempt exponential backoff.
 * Use {@link #NO_RETRY} to run a task exactly once with no retry on failure.
 *
 * @see JitteredBackoff
 * @see RetryManager
 * @since 0.1.0
 */
public final class RetryPolicy {

    public static final RetryPolicy DEFAULT = builder().build();
    public static final RetryPolicy NO_RETRY = builder().maxAttempts(1).build();

    private final int maxAttempts;
    private final Duration baseDelay;
    private final Duration maxDelay;
    private final double multiplier;
    private final double jitterFraction;

    private RetryPolicy(Builder b) {
        this.maxAttempts    = b.maxAttempts;
        this.baseDelay      = b.baseDelay;
        this.maxDelay       = b.maxDelay;
        this.multiplier     = b.multiplier;
        this.jitterFraction = b.jitterFraction;
    }

    public int getMaxAttempts()      { return maxAttempts; }
    public Duration getBaseDelay()   { return baseDelay; }
    public Duration getMaxDelay()    { return maxDelay; }
    public double getMultiplier()    { return multiplier; }
    public double getJitterFraction(){ return jitterFraction; }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private int maxAttempts    = 5;
        private Duration baseDelay = Duration.ofSeconds(1);
        private Duration maxDelay  = Duration.ofMinutes(5);
        private double multiplier  = 2.0;
        private double jitterFraction = 0.1;

        public Builder maxAttempts(int v)      { this.maxAttempts = v;    return this; }
        public Builder baseDelay(Duration v)   { this.baseDelay = v;      return this; }
        public Builder maxDelay(Duration v)    { this.maxDelay = v;       return this; }
        public Builder multiplier(double v)    { this.multiplier = v;     return this; }
        public Builder jitterFraction(double v){ this.jitterFraction = v; return this; }

        public RetryPolicy build() { return new RetryPolicy(this); }
    }
}
