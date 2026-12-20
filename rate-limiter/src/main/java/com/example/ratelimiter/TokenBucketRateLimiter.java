package com.example.ratelimiter;

import java.time.Clock;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-safe Token Bucket {@link RateLimiter} implementation.
 *
 * <p>Each {@link ClientResourceKey} receives an independent bucket initialized
 * at full {@code capacity}. Tokens refill continuously at
 * {@code refillRatePerSecond} (supporting fractional tokens), are capped at
 * {@code capacity}, and one token is consumed per accepted request.</p>
 */
public final class TokenBucketRateLimiter implements RateLimiter {

    private final double capacity;
    private final double refillRatePerSecond;
    private final Clock clock;
    private final ConcurrentHashMap<ClientResourceKey, TokenBucketState> clientBuckets =
            new ConcurrentHashMap<>();

    /**
     * Creates a token bucket limiter using the UTC system clock.
     *
     * @param capacity            maximum bucket size in tokens (must be finite and &ge; 1.0)
     * @param refillRatePerSecond tokens added per second (must be finite and &gt; 0.0)
     */
    public TokenBucketRateLimiter(double capacity, double refillRatePerSecond) {
        this(capacity, refillRatePerSecond, Clock.systemUTC());
    }

    /**
     * Creates a token bucket limiter with an injectable {@link Clock} for
     * deterministic testing.
     *
     * @param capacity            maximum bucket size in tokens (must be finite and &ge; 1.0)
     * @param refillRatePerSecond tokens added per second (must be finite and &gt; 0.0)
     * @param clock               time source (must not be null)
     */
    public TokenBucketRateLimiter(double capacity, double refillRatePerSecond, Clock clock) {
        if (!Double.isFinite(capacity) || capacity < 1.0) {
            throw new IllegalArgumentException("capacity must be finite and at least 1.0");
        }
        if (!Double.isFinite(refillRatePerSecond) || refillRatePerSecond <= 0.0) {
            throw new IllegalArgumentException("refillRatePerSecond must be finite and greater than 0.0");
        }
        if (clock == null) {
            throw new IllegalArgumentException("clock must not be null");
        }
        this.capacity = capacity;
        this.refillRatePerSecond = refillRatePerSecond;
        this.clock = clock;
    }

    @Override
    public RateLimitResult tryAcquire(String clientId, String resourceId) {
        ClientResourceKey key = new ClientResourceKey(clientId, resourceId);
        TokenBucketState bucket = clientBuckets.computeIfAbsent(
                key,
                ignored -> new TokenBucketState(capacity, refillRatePerSecond, clock.instant())
        );
        return bucket.tryAcquireResult(clock);
    }

    /**
     * Atomically removes tracked buckets that have refilled back to full
     * {@code capacity} and therefore hold no state different from a new key.
     * Safe to call concurrently with {@link #tryAcquire(String, String)}.
     *
     * @return number of idle full buckets removed
     */
    public int evictIdleKeys() {
        int evicted = 0;
        for (ClientResourceKey key : clientBuckets.keySet()) {
            boolean[] removed = {false};
            clientBuckets.computeIfPresent(key, (k, bucket) -> {
                if (bucket.isIdleFull(clock.instant())) {
                    removed[0] = true;
                    return null;
                }
                return bucket;
            });
            if (removed[0]) {
                evicted++;
            }
        }
        return evicted;
    }

    public double getCapacity() {
        return capacity;
    }

    public double getRefillRatePerSecond() {
        return refillRatePerSecond;
    }

    /**
     * Returns the current number of tracked (client, resource) buckets.
     */
    public int getTrackedKeyCount() {
        return clientBuckets.size();
    }
}
