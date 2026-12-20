package com.example.ratelimiter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Thread-safe per-(client, resource) state for the Sliding Window Log algorithm.
 *
 * <p>Stores timestamps of accepted requests in chronological order using an
 * {@link ArrayDeque}. Because timestamps are always appended at the tail and
 * expired timestamps are removed from the head, both insertion and eviction
 * operate in O(1) amortized time.</p>
 *
 * <p>Thread safety is achieved via intrinsic locking ({@code synchronized}) on
 * each individual {@code SlidingWindowState} instance. Different (client, resource)
 * pairs hold separate state instances and therefore execute without blocking
 * one another.</p>
 */
public final class SlidingWindowState {

    private final Deque<Instant> requestTimestamps = new ArrayDeque<>();

    /**
     * Atomically reads the current time, evicts expired timestamps outside the
     * rolling interval {@code (now - windowSize, now]}, and records the request
     * if fewer than {@code maxRequests} remain in the window.
     *
     * <p>Reading {@code clock.instant()} inside the {@code synchronized} block
     * guarantees that concurrent threads observe and append timestamps in
     * non-decreasing order for this key.</p>
     *
     * @param clock       time source used to obtain the current instant
     * @param maxRequests maximum number of allowed requests inside {@code windowSize}
     * @param windowSize  duration of the rolling window
     * @return {@link RateLimitResult} with remaining quota when allowed or {@code retryAfter} when rejected
     */
    public synchronized RateLimitResult tryAcquireResult(Clock clock, int maxRequests, Duration windowSize) {
        Instant now = clock.instant();
        Instant windowStart = now.minus(windowSize);

        evictExpired(windowStart);

        if (requestTimestamps.size() < maxRequests) {
            // Keep timestamps non-decreasing even if the wall clock ticks slightly backward
            Instant last = requestTimestamps.peekLast();
            Instant timestampToRecord = (last != null && now.isBefore(last)) ? last : now;
            requestTimestamps.addLast(timestampToRecord);
            long remaining = maxRequests - requestTimestamps.size();
            return RateLimitResult.allowed(remaining);
        }

        Instant oldest = requestTimestamps.peekFirst();
        Duration retryAfter = Duration.between(now, oldest.plus(windowSize));
        if (retryAfter.isNegative()) {
            retryAfter = Duration.ZERO;
        }
        return RateLimitResult.rejected(retryAfter);
    }

    /**
     * Convenience overload returning only whether the request was accepted.
     */
    public synchronized boolean tryAcquire(Clock clock, int maxRequests, Duration windowSize) {
        return tryAcquireResult(clock, maxRequests, windowSize).isAllowed();
    }

    /**
     * Evicts expired timestamps and reports whether this window is completely empty
     * (meaning it is semantically identical to a brand-new key and safe to remove).
     */
    public synchronized boolean isExpired(Instant now, Duration windowSize) {
        evictExpired(now.minus(windowSize));
        return requestTimestamps.isEmpty();
    }

    /**
     * Returns the number of currently tracked timestamps (primarily for diagnostics/tests).
     *
     * @return count of timestamps currently stored in this window
     */
    public synchronized int getCurrentRequestCount() {
        return requestTimestamps.size();
    }

    /**
     * Removes all timestamps at or before {@code windowStart}.
     * Caller must hold this instance's monitor lock.
     */
    private void evictExpired(Instant windowStart) {
        while (!requestTimestamps.isEmpty() && !requestTimestamps.peekFirst().isAfter(windowStart)) {
            requestTimestamps.pollFirst();
        }
    }
}
