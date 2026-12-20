package com.example.ratelimiter;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenBucketRateLimiterTest {

    private static final Instant START_TIME = Instant.parse("2026-01-01T00:00:00Z");

    private MutableClock clock;
    private RateLimiter limiter;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(START_TIME);
        limiter = RateLimiterFactory.createTokenBucket(3.0, 1.0, clock);
    }

    @Test
    @DisplayName("1. First request should be accepted")
    void firstRequestShouldBeAccepted() {
        assertTrue(limiter.allowRequest("client-1", "/search"));
    }

    @Test
    @DisplayName("2. Requests within capacity should be accepted")
    void requestsWithinCapacityShouldBeAccepted() {
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
    }

    @Test
    @DisplayName("3. Requests exceeding capacity should be rejected")
    void requestsExceedingCapacityShouldBeRejected() {
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));

        assertFalse(limiter.allowRequest("client-1", "/search"));
    }

    @Test
    @DisplayName("5. Tokens should refill continuously over time")
    void tokensShouldRefillOverTime() {
        // Exhaust bucket (3 -> 0)
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertFalse(limiter.allowRequest("client-1", "/search"));

        // Advance 2 seconds at 1 token/sec -> 2 tokens refilled
        clock.advanceBy(Duration.ofSeconds(2));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertFalse(limiter.allowRequest("client-1", "/search"));
    }

    @Test
    @DisplayName("6. Bucket capacity should never be exceeded")
    void bucketCapacityShouldNeverBeExceeded() {
        // Even after 1 hour of idle time, max burst remains strictly 3
        clock.advanceBy(Duration.ofHours(1));

        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertTrue(limiter.allowRequest("client-1", "/search"));
        assertFalse(limiter.allowRequest("client-1", "/search"));
    }

    @Test
    @DisplayName("7. Fractional token refill should accumulate accurately")
    void fractionalTokenRefillShouldWorkCorrectly() {
        // Rate = 0.5 tokens/sec => 1 token every 2 seconds
        RateLimiter halfRateLimiter = RateLimiterFactory.createTokenBucket(1.0, 0.5, clock);
        assertTrue(halfRateLimiter.allowRequest("client-1", "/export")); // 1.0 -> 0.0
        assertFalse(halfRateLimiter.allowRequest("client-1", "/export"));

        clock.advanceBy(Duration.ofSeconds(1)); // +0.5 tokens = 0.5
        assertFalse(halfRateLimiter.allowRequest("client-1", "/export"));

        clock.advanceBy(Duration.ofSeconds(1)); // +0.5 tokens = 1.0
        assertTrue(halfRateLimiter.allowRequest("client-1", "/export"));
        assertFalse(halfRateLimiter.allowRequest("client-1", "/export"));

        // Also test IEEE-754 tricky decimal rate (0.1 tokens/sec over 10 separate ticks)
        RateLimiter tenthRateLimiter = RateLimiterFactory.createTokenBucket(1.0, 0.1, clock);
        assertTrue(tenthRateLimiter.allowRequest("client-2", "/export")); // 1.0 -> 0.0
        for (int i = 0; i < 9; i++) {
            clock.advanceBy(Duration.ofSeconds(1));
            assertFalse(tenthRateLimiter.allowRequest("client-2", "/export"));
        }
        clock.advanceBy(Duration.ofSeconds(1)); // 10th second => ~1.0 token
        assertTrue(tenthRateLimiter.allowRequest("client-2", "/export"));
        assertFalse(tenthRateLimiter.allowRequest("client-2", "/export"));
    }

    @Test
    @DisplayName("8. Rejected requests should not consume tokens")
    void rejectedRequestsShouldNotConsumeTokens() {
        TokenBucketState state = new TokenBucketState(2.0, 0.5, START_TIME);

        // Drain 2 -> 0
        assertTrue(state.tryAcquire(clock));
        assertTrue(state.tryAcquire(clock));
        assertEquals(0.0, state.getAvailableTokens(clock), 1e-9);

        // Advance 1s -> 0.5 tokens accumulated
        clock.advanceBy(Duration.ofSeconds(1));
        assertFalse(state.tryAcquire(clock));
        assertFalse(state.tryAcquire(clock));
        assertEquals(0.5, state.getAvailableTokens(clock), 1e-9);

        // Advance another 1s -> 1.0 token total (prior 0.5 was preserved!)
        clock.advanceBy(Duration.ofSeconds(1));
        assertTrue(state.tryAcquire(clock));
        assertEquals(0.0, state.getAvailableTokens(clock), 1e-9);
    }

    @Test
    @DisplayName("9. Different clients should have independent buckets")
    void differentClientsShouldHaveIndependentLimits() {
        for (int i = 0; i < 3; i++) {
            assertTrue(limiter.allowRequest("alice", "/search"));
        }
        assertFalse(limiter.allowRequest("alice", "/search"));

        assertTrue(limiter.allowRequest("bob", "/search"));
        assertTrue(limiter.allowRequest("bob", "/search"));
        assertTrue(limiter.allowRequest("bob", "/search"));
        assertFalse(limiter.allowRequest("bob", "/search"));
    }

    @Test
    @DisplayName("10. Different resources should have independent buckets")
    void differentResourcesShouldHaveIndependentLimits() {
        for (int i = 0; i < 3; i++) {
            assertTrue(limiter.allowRequest("alice", "/search"));
        }
        assertFalse(limiter.allowRequest("alice", "/search"));

        assertTrue(limiter.allowRequest("alice", "/checkout"));
        assertTrue(limiter.allowRequest("alice", "/checkout"));
        assertTrue(limiter.allowRequest("alice", "/checkout"));
        assertFalse(limiter.allowRequest("alice", "/checkout"));
    }

    @Test
    @DisplayName("Backward clock jump should not corrupt token balance")
    void backwardClockJumpIsHandledSafely() {
        TokenBucketState state = new TokenBucketState(2.0, 1.0, START_TIME);
        assertTrue(state.tryAcquire(clock)); // 2.0 -> 1.0

        clock.setInstant(START_TIME.minusSeconds(10));
        assertTrue(state.tryAcquire(clock)); // 1.0 -> 0.0 (no negative refill)
        assertFalse(state.tryAcquire(clock));
    }

    @Test
    @DisplayName("12. Invalid configurations and inputs should throw IllegalArgumentException")
    void invalidConfigurationsShouldThrowException() {
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(0.0, 1.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(0.5, 1.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(-2.0, 1.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(Double.NaN, 1.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(Double.POSITIVE_INFINITY, 1.0, clock));

        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(3.0, 0.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(3.0, -1.0, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(3.0, Double.NaN, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(3.0, Double.POSITIVE_INFINITY, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new TokenBucketRateLimiter(3.0, 1.0, null));

        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest(null, "/search"));
        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest("alice", " "));
    }

    @Test
    @DisplayName("tryAcquire returns accurate remaining tokens and retryAfter duration")
    void tryAcquireReturnsRemainingAndRetryAfter() {
        RateLimiter halfRate = RateLimiterFactory.createTokenBucket(2.0, 0.5, clock);

        RateLimitResult r1 = halfRate.tryAcquire("alice", "/export");
        assertTrue(r1.isAllowed());
        assertEquals(1, r1.getRemaining());
        assertEquals(Duration.ZERO, r1.getRetryAfter());

        RateLimitResult r2 = halfRate.tryAcquire("alice", "/export");
        assertTrue(r2.isAllowed());
        assertEquals(0, r2.getRemaining());

        // Empty at 0.5 tokens/sec => 2 seconds to earn 1 token
        RateLimitResult r3 = halfRate.tryAcquire("alice", "/export");
        assertFalse(r3.isAllowed());
        assertEquals(Duration.ofSeconds(2), r3.getRetryAfter());

        // Advance 1s => 0.5 tokens accumulated => 1 second remaining
        clock.advanceBy(Duration.ofSeconds(1));
        RateLimitResult r4 = halfRate.tryAcquire("alice", "/export");
        assertFalse(r4.isAllowed());
        assertEquals(Duration.ofSeconds(1), r4.getRetryAfter());
    }

    @Test
    @DisplayName("evictIdleKeys removes only full idle buckets without losing partial state")
    void evictIdleKeysRemovesOnlyFullBuckets() {
        TokenBucketRateLimiter tbLimiter =
                (TokenBucketRateLimiter) RateLimiterFactory.createTokenBucket(2.0, 1.0, clock);

        assertTrue(tbLimiter.allowRequest("alice", "/search")); // alice: 1/2
        clock.advanceBy(Duration.ofSeconds(1));                 // alice refills back to 2/2 (full!)
        assertTrue(tbLimiter.allowRequest("bob", "/search"));   // bob: 1/2 (active)
        assertEquals(2, tbLimiter.getTrackedKeyCount());

        // Only alice is full & safe to evict; bob must stay
        assertEquals(1, tbLimiter.evictIdleKeys());
        assertEquals(1, tbLimiter.getTrackedKeyCount());

        // Bob still has exactly 1 token left
        assertEquals(0, tbLimiter.tryAcquire("bob", "/search").getRemaining());
        assertFalse(tbLimiter.allowRequest("bob", "/search"));
    }
}
