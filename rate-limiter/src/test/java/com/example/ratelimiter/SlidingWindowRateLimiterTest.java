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

class SlidingWindowRateLimiterTest {

    private static final Instant START_TIME = Instant.parse("2026-01-01T00:00:00Z");

    private MutableClock clock;
    private RateLimiter limiter;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(START_TIME);
        limiter = RateLimiterFactory.createSlidingWindow(3, Duration.ofSeconds(10), clock);
    }

    @Test
    @DisplayName("1. First request should be accepted")
    void firstRequestShouldBeAccepted() {
        assertTrue(limiter.allowRequest("client-1", "/orders"));
    }

    @Test
    @DisplayName("2. Requests within the configured limit should be accepted")
    void requestsWithinLimitShouldBeAccepted() {
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        clock.advanceBy(Duration.ofSeconds(2));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        clock.advanceBy(Duration.ofSeconds(2));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
    }

    @Test
    @DisplayName("3. Requests exceeding the configured limit should be rejected")
    void requestsExceedingLimitShouldBeRejected() {
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));

        assertFalse(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));
    }

    @Test
    @DisplayName("4. Expired requests should be removed in a rolling window")
    void expiredRequestsShouldBeRemoved() {
        // t = 0s: req 1
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        // t = 4s: req 2
        clock.advanceBy(Duration.ofSeconds(4));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        // t = 8s: req 3 (limit reached)
        clock.advanceBy(Duration.ofSeconds(4));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));

        // t = 9.999s: req 1 has NOT expired yet
        clock.advanceBy(Duration.ofMillis(1999));
        assertFalse(limiter.allowRequest("client-1", "/orders"));

        // t = 10.000s: req 1 expires; exactly one slot opens
        clock.advanceBy(Duration.ofMillis(1));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));

        // t = 14.000s: req 2 expires; another slot opens
        clock.advanceBy(Duration.ofSeconds(4));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));
    }

    @Test
    @DisplayName("Rejected requests must not occupy slots in the window")
    void rejectedRequestsDoNotConsumeWindowSlots() {
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));

        // Fire rejected requests midway through the window
        clock.advanceBy(Duration.ofSeconds(5));
        assertFalse(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));

        // At t = 10s, all 3 original requests expire; rejected ones must not block
        clock.advanceBy(Duration.ofSeconds(5));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertTrue(limiter.allowRequest("client-1", "/orders"));
        assertFalse(limiter.allowRequest("client-1", "/orders"));
    }

    @Test
    @DisplayName("9. Different clients should have independent limits")
    void differentClientsShouldHaveIndependentLimits() {
        for (int i = 0; i < 3; i++) {
            assertTrue(limiter.allowRequest("alice", "/orders"));
        }
        assertFalse(limiter.allowRequest("alice", "/orders"));

        // Bob has a completely separate window
        assertTrue(limiter.allowRequest("bob", "/orders"));
        assertTrue(limiter.allowRequest("bob", "/orders"));
        assertTrue(limiter.allowRequest("bob", "/orders"));
        assertFalse(limiter.allowRequest("bob", "/orders"));
    }

    @Test
    @DisplayName("10. Different resources should have independent limits")
    void differentResourcesShouldHaveIndependentLimits() {
        for (int i = 0; i < 3; i++) {
            assertTrue(limiter.allowRequest("alice", "/orders"));
        }
        assertFalse(limiter.allowRequest("alice", "/orders"));

        // Same client, different resource has a completely separate window
        assertTrue(limiter.allowRequest("alice", "/payments"));
        assertTrue(limiter.allowRequest("alice", "/payments"));
        assertTrue(limiter.allowRequest("alice", "/payments"));
        assertFalse(limiter.allowRequest("alice", "/payments"));
    }

    @Test
    @DisplayName("State count reflects evicted entries after window expiration")
    void stateEvictsExpiredTimestamps() {
        SlidingWindowState state = new SlidingWindowState();
        assertTrue(state.tryAcquire(clock, 3, Duration.ofSeconds(10)));
        assertTrue(state.tryAcquire(clock, 3, Duration.ofSeconds(10)));
        assertEquals(2, state.getCurrentRequestCount());

        clock.advanceBy(Duration.ofSeconds(11));
        assertTrue(state.tryAcquire(clock, 3, Duration.ofSeconds(10)));
        assertEquals(1, state.getCurrentRequestCount());
    }

    @Test
    @DisplayName("12. Invalid configurations and inputs should throw IllegalArgumentException")
    void invalidConfigurationsShouldThrowException() {
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(0, Duration.ofSeconds(10), clock));
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(-5, Duration.ofSeconds(10), clock));
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(3, Duration.ZERO, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(3, Duration.ofSeconds(-1), clock));
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(3, null, clock));
        assertThrows(IllegalArgumentException.class,
                () -> new SlidingWindowRateLimiter(3, Duration.ofSeconds(10), null));

        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest(null, "/orders"));
        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest("  ", "/orders"));
        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest("alice", null));
        assertThrows(IllegalArgumentException.class, () -> limiter.allowRequest("alice", ""));
    }

    @Test
    @DisplayName("tryAcquire returns accurate remaining quota and retryAfter duration")
    void tryAcquireReturnsRemainingAndRetryAfter() {
        RateLimitResult r1 = limiter.tryAcquire("alice", "/orders");
        assertTrue(r1.isAllowed());
        assertEquals(2, r1.getRemaining());
        assertEquals(Duration.ZERO, r1.getRetryAfter());

        clock.advanceBy(Duration.ofSeconds(3));
        assertEquals(1, limiter.tryAcquire("alice", "/orders").getRemaining());

        clock.advanceBy(Duration.ofSeconds(3));
        assertEquals(0, limiter.tryAcquire("alice", "/orders").getRemaining());

        // At t = 6s, oldest request (t = 0s) expires at t = 10s => retryAfter = 4s
        RateLimitResult rejected = limiter.tryAcquire("alice", "/orders");
        assertFalse(rejected.isAllowed());
        assertEquals(0, rejected.getRemaining());
        assertEquals(Duration.ofSeconds(4), rejected.getRetryAfter());
    }

    @Test
    @DisplayName("evictIdleKeys removes only fully expired windows without losing active state")
    void evictIdleKeysRemovesOnlyExpiredEntries() {
        SlidingWindowRateLimiter swLimiter =
                (SlidingWindowRateLimiter) RateLimiterFactory.createSlidingWindow(2, Duration.ofSeconds(10), clock);

        assertTrue(swLimiter.allowRequest("alice", "/orders")); // t = 0s
        clock.advanceBy(Duration.ofSeconds(6));
        assertTrue(swLimiter.allowRequest("bob", "/orders"));   // t = 6s
        assertEquals(2, swLimiter.getTrackedKeyCount());

        // At t = 10s, alice expired while bob is still active
        clock.advanceBy(Duration.ofSeconds(4));
        assertEquals(1, swLimiter.evictIdleKeys());
        assertEquals(1, swLimiter.getTrackedKeyCount());

        // Bob's state is preserved (only 1 slot left)
        assertEquals(0, swLimiter.tryAcquire("bob", "/orders").getRemaining());
        assertFalse(swLimiter.allowRequest("bob", "/orders"));
    }
}
