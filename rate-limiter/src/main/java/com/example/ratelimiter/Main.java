package com.example.ratelimiter;

import java.time.Duration;

/**
 * Runnable demonstration of both Sliding Window and Token Bucket rate limiters,
 * including rich {@link RateLimitResult} metadata and lossless idle-key eviction.
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws InterruptedException {
        demonstrateSlidingWindow();
        System.out.println();
        demonstrateTokenBucket();
    }

    private static void demonstrateSlidingWindow() throws InterruptedException {
        System.out.println("=== Sliding Window Rate Limiter (3 req / 1 second) ===");
        SlidingWindowRateLimiter limiter =
                (SlidingWindowRateLimiter) RateLimiterFactory.createSlidingWindow(3, Duration.ofSeconds(1));

        for (int i = 1; i <= 5; i++) {
            RateLimitResult result = limiter.tryAcquire("user-alice", "/api/orders");
            System.out.printf("user-alice  /api/orders   req #%d -> %s%n", i, format(result));
        }

        // Independent client and independent resource
        System.out.printf("user-bob    /api/orders   req #1 -> %s%n",
                format(limiter.tryAcquire("user-bob", "/api/orders")));
        System.out.printf("user-alice  /api/profile  req #1 -> %s%n",
                format(limiter.tryAcquire("user-alice", "/api/profile")));
        System.out.printf("Tracked keys before expiration: %d%n", limiter.getTrackedKeyCount());

        System.out.println("Waiting 1.05s for the rolling window to expire...");
        Thread.sleep(1050);

        int evicted = limiter.evictIdleKeys();
        System.out.printf("Evicted %d idle keys (remaining tracked: %d)%n",
                evicted, limiter.getTrackedKeyCount());
        System.out.printf("user-alice  /api/orders   after window -> %s%n",
                format(limiter.tryAcquire("user-alice", "/api/orders")));
    }

    private static void demonstrateTokenBucket() throws InterruptedException {
        System.out.println("=== Token Bucket Rate Limiter (capacity=3, refill=2 tokens/sec) ===");
        TokenBucketRateLimiter limiter =
                (TokenBucketRateLimiter) RateLimiterFactory.createTokenBucket(3.0, 2.0);

        for (int i = 1; i <= 5; i++) {
            RateLimitResult result = limiter.tryAcquire("user-alice", "/api/search");
            System.out.printf("user-alice  /api/search   req #%d -> %s%n", i, format(result));
        }

        System.out.println("Waiting 550ms (~1.1 tokens should refill)...");
        Thread.sleep(550);

        System.out.printf("user-alice  /api/search   after 550ms #1 -> %s%n",
                format(limiter.tryAcquire("user-alice", "/api/search")));
        System.out.printf("user-alice  /api/search   after 550ms #2 -> %s%n",
                format(limiter.tryAcquire("user-alice", "/api/search")));
    }

    private static String format(RateLimitResult result) {
        if (result.isAllowed()) {
            return "ALLOWED (remaining=" + result.getRemaining() + ")";
        }
        return "REJECTED 429 (retryAfter=" + result.getRetryAfter().toMillis() + "ms)";
    }
}
