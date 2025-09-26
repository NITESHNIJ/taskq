package com.taskq.core;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Wraps {@link ExponentialBackoff} and adds randomised jitter to each delay.
 *
 * <p>Formula:
 * <pre>
 *   jitter = ThreadLocalRandom.current().nextDouble() * baseDelay * jitterFraction
 *   finalDelay = exponentialDelay + jitter
 * </pre>
 *
 * <p>Why jitter matters: without it, 1 000 tasks that fail simultaneously all
 * retry at the same instant, potentially re-triggering the failure (thundering
 * herd). With 10 % jitter and a 1 s base delay the retries spread across a
 * ~100 ms window — peak load on recovery drops by ~10x.
 *
 * <p>{@link ThreadLocalRandom} is used instead of {@link java.util.Random}
 * because it avoids CAS contention when many worker threads compute jitter
 * concurrently.
 */
public final class JitteredBackoff {

    private final ExponentialBackoff base;
    private final double jitterFraction;

    public JitteredBackoff(ExponentialBackoff base, double jitterFraction) {
        if (jitterFraction < 0 || jitterFraction > 1)
            throw new IllegalArgumentException("jitterFraction must be in [0, 1]");
        this.base           = base;
        this.jitterFraction = jitterFraction;
    }

    /**
     * Compute the jittered delay for {@code attempt} (1-based).
     *
     * <p>The jitter component is always non-negative, so the returned value is
     * always &ge; the pure exponential delay. This is "additive jitter" — the
     * simplest approach and sufficient for most backoff use-cases.
     *
     * @param attempt 1-based retry attempt number
     * @return jittered duration
     */
    public Duration delayFor(int attempt) {
        Duration exponential = base.delayFor(attempt);
        long jitterMillis = computeJitterMillis();
        return exponential.plusMillis(jitterMillis);
    }

    private long computeJitterMillis() {
        double baseMillis = base.getBaseDelay().toMillis();
        double maxJitter  = baseMillis * jitterFraction;
        return Math.round(ThreadLocalRandom.current().nextDouble() * maxJitter);
    }

    /** Build directly from a {@link RetryPolicy}. */
    public static JitteredBackoff from(RetryPolicy policy) {
        return new JitteredBackoff(
                ExponentialBackoff.from(policy),
                policy.getJitterFraction()
        );
    }

    public double getJitterFraction() { return jitterFraction; }
    public ExponentialBackoff getBase() { return base; }
}
