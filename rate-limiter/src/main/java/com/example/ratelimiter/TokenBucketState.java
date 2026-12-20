package com.example.ratelimiter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe per-(client, resource) state for the Token Bucket algorithm.
 *
 * <p>Uses continuous lazy replenishment: instead of running a background timer
 * thread for every client/resource, tokens are calculated on demand from the
 * elapsed time since the previous refill. Fractional tokens accumulate cleanly
 * as a {@code double}, and the balance is strictly capped at {@code capacity}.</p>
 *
 * <p>Thread safety is achieved via a per-bucket {@link ReentrantLock}, ensuring
 * atomic refill-check-consume updates with zero race conditions and zero double
 * token consumption, while keeping contention isolated to a single key.</p>
 */
public final class TokenBucketState {

    /**
     * Small floating-point tolerance to handle IEEE-754 rounding errors such as
     * adding {@code 0.1} ten times resulting in {@code 0.9999999999999999}.
     */
    private static final double EPSILON = 1e-12;
    private static final double NANOS_PER_SECOND = 1_000_000_000.0;

    private final ReentrantLock lock = new ReentrantLock();
    private final double capacity;
    private final double refillRatePerSecond;

    private double availableTokens;
    private Instant lastRefillTimestamp;

    /**
     * Creates a new full token bucket initialized at {@code initialTimestamp}.
     *
     * @param capacity            maximum tokens the bucket can hold (&ge; 1.0)
     * @param refillRatePerSecond continuous refill rate in tokens per second (&gt; 0.0)
     * @param initialTimestamp    starting timestamp for refill calculations
     */
    public TokenBucketState(double capacity, double refillRatePerSecond, Instant initialTimestamp) {
        this.capacity = capacity;
        this.refillRatePerSecond = refillRatePerSecond;
        this.availableTokens = capacity;
        this.lastRefillTimestamp = initialTimestamp;
    }

    /**
     * Atomically refills the bucket up to the current instant and attempts to
     * consume exactly one token. Rejected requests do not consume any tokens.
     *
     * @param clock time source used to obtain the current instant
     * @return {@link RateLimitResult} with remaining whole tokens or {@code retryAfter} delay
     */
    public RateLimitResult tryAcquireResult(Clock clock) {
        lock.lock();
        try {
            Instant now = clock.instant();
            refill(now);

            if (availableTokens + EPSILON >= 1.0) {
                availableTokens = Math.max(0.0, availableTokens - 1.0);
                long remaining = (long) Math.floor(availableTokens + EPSILON);
                return RateLimitResult.allowed(remaining);
            }

            double deficit = Math.max(0.0, 1.0 - availableTokens);
            double secondsUntilNextToken = deficit / refillRatePerSecond;
            long wholeSeconds = (long) Math.floor(secondsUntilNextToken);
            long extraNanos = (long) Math.ceil((secondsUntilNextToken - wholeSeconds) * NANOS_PER_SECOND);
            Duration retryAfter = Duration.ofSeconds(wholeSeconds, extraNanos);
            return RateLimitResult.rejected(retryAfter);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Convenience overload returning only whether one token was consumed.
     */
    public boolean tryAcquire(Clock clock) {
        return tryAcquireResult(clock).isAllowed();
    }

    /**
     * Refills the bucket up to {@code now} and returns {@code true} if it is back
     * at full {@code capacity} (meaning it holds no debt and is safe to evict).
     */
    public boolean isIdleFull(Instant now) {
        lock.lock();
        try {
            refill(now);
            return availableTokens + EPSILON >= capacity;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Refills the bucket up to {@code now} and returns the current token balance
     * (primarily for diagnostics and inspection).
     *
     * @param clock time source used to obtain the current instant
     * @return current available tokens after lazy refill
     */
    public double getAvailableTokens(Clock clock) {
        lock.lock();
        try {
            refill(clock.instant());
            return availableTokens;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Lazily adds tokens earned during {@code [lastRefillTimestamp, now]}.
     * Caller must hold {@link #lock}.
     */
    private void refill(Instant now) {
        // Guard against backward clock adjustments (e.g., NTP sync)
        if (!now.isAfter(lastRefillTimestamp)) {
            return;
        }

        Duration elapsed = Duration.between(lastRefillTimestamp, now);
        double elapsedSeconds = elapsed.getSeconds() + (elapsed.getNano() / NANOS_PER_SECOND);
        double tokensToAdd = elapsedSeconds * refillRatePerSecond;

        availableTokens = Math.min(capacity, availableTokens + tokensToAdd);
        lastRefillTimestamp = now;
    }
}
