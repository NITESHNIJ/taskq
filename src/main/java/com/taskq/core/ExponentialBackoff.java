package com.taskq.core;

import java.time.Duration;

/**
 * Computes exponential backoff delay for a given attempt number.
 *
 * <p>Formula (without jitter):
 * <pre>
 *   delay = min(baseDelay * multiplier^(attempt-1), maxDelay)
 * </pre>
 *
 * Attempt numbering starts at 1 (the first retry after the initial failure).
 *
 * <p>Jitter is applied separately in {@link JitteredBackoff} so that the
 * pure exponential curve can be tested independently.
 */
public final class ExponentialBackoff {

    private final Duration baseDelay;
    private final Duration maxDelay;
    private final double   multiplier;

    public ExponentialBackoff(Duration baseDelay, Duration maxDelay, double multiplier) {
        if (baseDelay.isNegative() || baseDelay.isZero())
            throw new IllegalArgumentException("baseDelay must be positive");
        if (maxDelay.compareTo(baseDelay) < 0)
            throw new IllegalArgumentException("maxDelay must be >= baseDelay");
        if (multiplier < 1.0)
            throw new IllegalArgumentException("multiplier must be >= 1.0");

        this.baseDelay  = baseDelay;
        this.maxDelay   = maxDelay;
        this.multiplier = multiplier;
    }

    /**
     * Compute the backoff delay for {@code attempt} (1-based).
     *
     * @param attempt 1-based retry attempt number
     * @return delay duration, capped at {@code maxDelay}
     */
    public Duration delayFor(int attempt) {
        if (attempt < 1) throw new IllegalArgumentException("attempt must be >= 1");

        // use double arithmetic to avoid long overflow for large exponents
        double baseSecs = baseDelay.toMillis() / 1000.0;
        double maxSecs  = maxDelay.toMillis()  / 1000.0;
        double rawSecs  = baseSecs * Math.pow(multiplier, attempt - 1);
        double cappedSecs = Math.min(rawSecs, maxSecs);

        long millis = Math.round(cappedSecs * 1000.0);
        return Duration.ofMillis(millis);
    }

    /**
     * Build an instance directly from a {@link RetryPolicy}.
     */
    public static ExponentialBackoff from(RetryPolicy policy) {
        return new ExponentialBackoff(
                policy.getBaseDelay(),
                policy.getMaxDelay(),
                policy.getMultiplier()
        );
    }

    public Duration getBaseDelay()  { return baseDelay; }
    public Duration getMaxDelay()   { return maxDelay; }
    public double   getMultiplier() { return multiplier; }
}
