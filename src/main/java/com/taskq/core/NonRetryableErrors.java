package com.taskq.core;

/**
 * Factory helpers for wrapping known-permanent failures as
 * {@link NonRetryableException} so handlers stay readable.
 *
 * <p>Usage in a handler:
 * <pre>
 *   try {
 *       db.insert(record);
 *   } catch (UniqueConstraintException e) {
 *       throw NonRetryableErrors.wrap("Duplicate record, skipping", e);
 *   }
 * </pre>
 */
public final class NonRetryableErrors {

    private NonRetryableErrors() {}

    /** Wrap an existing exception as non-retryable. */
    public static NonRetryableException wrap(String message, Throwable cause) {
        return new NonRetryableException(message, cause);
    }

    /** Create a non-retryable error with just a message. */
    public static NonRetryableException of(String message) {
        return new NonRetryableException(message);
    }

    /**
     * Check whether a throwable (or any of its causes) signals a permanent failure.
     * Used by retry logic to detect {@link NonRetryableException} wrapped inside
     * {@link java.util.concurrent.ExecutionException}.
     */
    public static boolean isPermanent(Throwable t) {
        Throwable current = t;
        while (current != null) {
            if (current instanceof NonRetryableException) return true;
            current = current.getCause();
        }
        return false;
    }

    /**
     * Unwrap the innermost {@link NonRetryableException} from a cause chain,
     * or return {@code null} if none found.
     */
    public static NonRetryableException unwrap(Throwable t) {
        Throwable current = t;
        while (current != null) {
            if (current instanceof NonRetryableException nre) return nre;
            current = current.getCause();
        }
        return null;
    }
}
