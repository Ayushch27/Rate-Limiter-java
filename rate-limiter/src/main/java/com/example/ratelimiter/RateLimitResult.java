package com.example.ratelimiter;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable decision returned by {@link RateLimiter#tryAcquire(String, String)}.
 *
 * <p>Provides the metadata backend services need to populate standard HTTP
 * rate-limit response headers such as {@code X-RateLimit-Remaining} and
 * {@code Retry-After}.</p>
 */
public final class RateLimitResult {

    private final boolean allowed;
    private final long remaining;
    private final Duration retryAfter;

    private RateLimitResult(boolean allowed, long remaining, Duration retryAfter) {
        this.allowed = allowed;
        this.remaining = remaining;
        this.retryAfter = retryAfter;
    }

    /**
     * Creates an allowed decision with the remaining quota available right now.
     *
     * @param remaining non-negative number of additional immediate requests allowed
     */
    public static RateLimitResult allowed(long remaining) {
        if (remaining < 0) {
            throw new IllegalArgumentException("remaining must not be negative");
        }
        return new RateLimitResult(true, remaining, Duration.ZERO);
    }

    /**
     * Creates a rejected decision indicating how long the client should wait
     * before retrying.
     *
     * @param retryAfter non-null, non-negative duration until the next request can succeed
     */
    public static RateLimitResult rejected(Duration retryAfter) {
        if (retryAfter == null || retryAfter.isNegative()) {
            throw new IllegalArgumentException("retryAfter must be non-null and non-negative");
        }
        return new RateLimitResult(false, 0, retryAfter);
    }

    public boolean isAllowed() {
        return allowed;
    }

    public long getRemaining() {
        return remaining;
    }

    public Duration getRetryAfter() {
        return retryAfter;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof RateLimitResult other)) {
            return false;
        }
        return allowed == other.allowed
                && remaining == other.remaining
                && retryAfter.equals(other.retryAfter);
    }

    @Override
    public int hashCode() {
        return Objects.hash(allowed, remaining, retryAfter);
    }

    @Override
    public String toString() {
        return allowed
                ? "RateLimitResult{allowed=true, remaining=" + remaining + "}"
                : "RateLimitResult{allowed=false, retryAfter=" + retryAfter + "}";
    }
}
