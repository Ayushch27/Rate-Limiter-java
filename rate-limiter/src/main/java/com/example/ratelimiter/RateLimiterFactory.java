package com.example.ratelimiter;

import java.time.Clock;
import java.time.Duration;

/**
 * Factory for creating {@link RateLimiter} instances without coupling callers
 * to concrete implementations.
 */
public final class RateLimiterFactory {

    private RateLimiterFactory() {
        // Utility class: prevent instantiation
    }

    /**
     * Creates a Sliding Window rate limiter backed by the UTC system clock.
     */
    public static RateLimiter createSlidingWindow(int maxRequests, Duration windowSize) {
        return new SlidingWindowRateLimiter(maxRequests, windowSize);
    }

    /**
     * Creates a Sliding Window rate limiter backed by a custom {@link Clock}.
     */
    public static RateLimiter createSlidingWindow(int maxRequests, Duration windowSize, Clock clock) {
        return new SlidingWindowRateLimiter(maxRequests, windowSize, clock);
    }

    /**
     * Creates a Token Bucket rate limiter backed by the UTC system clock.
     */
    public static RateLimiter createTokenBucket(double capacity, double refillRatePerSecond) {
        return new TokenBucketRateLimiter(capacity, refillRatePerSecond);
    }

    /**
     * Creates a Token Bucket rate limiter backed by a custom {@link Clock}.
     */
    public static RateLimiter createTokenBucket(double capacity, double refillRatePerSecond, Clock clock) {
        return new TokenBucketRateLimiter(capacity, refillRatePerSecond, clock);
    }
}
