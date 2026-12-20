package com.example.ratelimiter;

import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe Sliding Window Log {@link RateLimiter} implementation.
 *
 * <p>Allows at most {@code maxRequests} inside any rolling interval of length
 * {@code windowSize} independently for every {@link ClientResourceKey}.</p>
 *
 * <p>Uses {@link ConcurrentHashMap} for lock-free reads and atomic per-key state
 * initialization via {@code computeIfAbsent}. Actual timestamp tracking and
 * expiration are delegated to {@link SlidingWindowState}.</p>
 */
public final class SlidingWindowRateLimiter implements RateLimiter {

    private final int maxRequests;
    private final Duration windowSize;
    private final Clock clock;
    private final ConcurrentHashMap<ClientResourceKey, SlidingWindowState> clientWindows =
            new ConcurrentHashMap<>();

    /**
     * Creates a sliding window limiter using the UTC system clock.
     *
     * @param maxRequests maximum allowed requests per window (must be &gt; 0)
     * @param windowSize  rolling time window duration (must be positive)
     */
    public SlidingWindowRateLimiter(int maxRequests, Duration windowSize) {
        this(maxRequests, windowSize, Clock.systemUTC());
    }

    /**
     * Creates a sliding window limiter with an injectable {@link Clock} for
     * deterministic testing.
     *
     * @param maxRequests maximum allowed requests per window (must be &gt; 0)
     * @param windowSize  rolling time window duration (must be positive)
     * @param clock       time source (must not be null)
     */
    public SlidingWindowRateLimiter(int maxRequests, Duration windowSize, Clock clock) {
        if (maxRequests <= 0) {
            throw new IllegalArgumentException("maxRequests must be greater than 0");
        }
        if (windowSize == null || windowSize.isZero() || windowSize.isNegative()) {
            throw new IllegalArgumentException("windowSize must be a positive non-null duration");
        }
        if (clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.maxRequests = maxRequests;
        this.windowSize = windowSize;
        this.clock = clock;
    }

    @Override
    public RateLimitResult tryAcquire(String clientId, String resourceId) {
        ClientResourceKey key = new ClientResourceKey(clientId, resourceId);
        SlidingWindowState state = clientWindows.computeIfAbsent(key, ignored -> new SlidingWindowState());
        return state.tryAcquireResult(clock, maxRequests, windowSize);
    }

    /**
     * Atomically removes tracked keys whose rolling window contains zero active
     * timestamps. Safe to call concurrently with {@link #tryAcquire(String, String)};
     * {@code computeIfPresent} prevents losing an update on a key being evicted.
     *
     * @return number of idle keys removed
     */
    public int evictIdleKeys() {
        int evicted = 0;
        for (ClientResourceKey key : clientWindows.keySet()) {
            boolean[] removed = {false};
            clientWindows.computeIfPresent(key, (k, state) -> {
                if (state.isExpired(clock.instant(), windowSize)) {
                    removed[0] = true;
                    return null;
                }
                return state;
            });
            if (removed[0]) {
                evicted++;
            }
        }
        return evicted;
    }

    public int getMaxRequests() {
        return maxRequests;
    }

    public Duration getWindowSize() {
        return windowSize;
    }

    /**
     * Returns the current number of tracked (client, resource) entries.
     */
    public int getTrackedKeyCount() {
        return clientWindows.size();
    }
}
