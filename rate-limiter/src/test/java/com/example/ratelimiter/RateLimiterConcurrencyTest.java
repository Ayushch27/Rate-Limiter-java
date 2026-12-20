package com.example.ratelimiter;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RateLimiterConcurrencyTest {

    private static final Instant START_TIME = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    @DisplayName("11a. Sliding Window allows exactly maxRequests under high concurrency")
    void slidingWindowEnforcesExactLimitUnderContention() throws Exception {
        int maxRequests = 15;
        int totalThreads = 60;
        MutableClock clock = new MutableClock(START_TIME);
        RateLimiter limiter = RateLimiterFactory.createSlidingWindow(maxRequests, Duration.ofSeconds(10), clock);

        int accepted = runConcurrentBurst(totalThreads, () -> limiter.allowRequest("client-hot", "/api/flash-sale"));

        assertEquals(maxRequests, accepted,
                "Sliding Window must accept strictly " + maxRequests + " concurrent requests");
    }

    @Test
    @DisplayName("11b. Token Bucket prevents double token consumption under high concurrency")
    void tokenBucketEnforcesExactCapacityUnderContention() throws Exception {
        int capacity = 15;
        int totalThreads = 60;
        MutableClock clock = new MutableClock(START_TIME);
        RateLimiter limiter = RateLimiterFactory.createTokenBucket(capacity, 1.0, clock);

        int accepted = runConcurrentBurst(totalThreads, () -> limiter.allowRequest("client-hot", "/api/flash-sale"));

        assertEquals(capacity, accepted,
                "Token Bucket must accept strictly " + capacity + " concurrent requests (no double consumption)");
    }

    @Test
    @DisplayName("11c. Concurrent multi-client and multi-resource traffic stays isolated")
    void concurrentRequestsStayIsolatedAcrossClientsAndResources() throws Exception {
        int limit = 5;
        int requestsPerKey = 12;
        String[] clients = {"c1", "c2", "c3", "c4"};
        String[] resources = {"/r1", "/r2", "/r3"};

        MutableClock clock = new MutableClock(START_TIME);
        RateLimiter slidingWindow = RateLimiterFactory.createSlidingWindow(limit, Duration.ofSeconds(10), clock);
        RateLimiter tokenBucket = RateLimiterFactory.createTokenBucket(limit, 1.0, clock);

        verifyPerKeyExactLimit(slidingWindow, clients, resources, requestsPerKey, limit);
        verifyPerKeyExactLimit(tokenBucket, clients, resources, requestsPerKey, limit);
    }

    @Test
    @DisplayName("11d. Sliding Window and Token Bucket handle concurrent refill/expiration waves")
    void concurrentWavesAfterTimeAdvance() throws Exception {
        MutableClock clock = new MutableClock(START_TIME);
        RateLimiter slidingWindow = RateLimiterFactory.createSlidingWindow(10, Duration.ofSeconds(5), clock);
        RateLimiter tokenBucket = RateLimiterFactory.createTokenBucket(10.0, 2.0, clock);

        // Wave 1: 40 concurrent requests
        assertEquals(10, runConcurrentBurst(40, () -> slidingWindow.allowRequest("u1", "/api")));
        assertEquals(10, runConcurrentBurst(40, () -> tokenBucket.allowRequest("u1", "/api")));

        // Advance 2 seconds: Sliding Window still full; Token Bucket gains 4 tokens
        clock.advanceBy(Duration.ofSeconds(2));
        assertEquals(0, runConcurrentBurst(20, () -> slidingWindow.allowRequest("u1", "/api")));
        assertEquals(4, runConcurrentBurst(20, () -> tokenBucket.allowRequest("u1", "/api")));

        // Advance 3 more seconds (total +5s): Sliding Window expires all 10; Token Bucket gains 6 tokens
        clock.advanceBy(Duration.ofSeconds(3));
        assertEquals(10, runConcurrentBurst(30, () -> slidingWindow.allowRequest("u1", "/api")));
        assertEquals(6, runConcurrentBurst(30, () -> tokenBucket.allowRequest("u1", "/api")));
    }

    private void verifyPerKeyExactLimit(
            RateLimiter limiter,
            String[] clients,
            String[] resources,
            int requestsPerKey,
            int expectedAcceptedPerKey
    ) throws Exception {
        int keyCount = clients.length * resources.length;
        int totalTasks = keyCount * requestsPerKey;
        ExecutorService executor = Executors.newFixedThreadPool(totalTasks);
        CountDownLatch readyLatch = new CountDownLatch(totalTasks);
        CountDownLatch startLatch = new CountDownLatch(1);
        Map<String, AtomicInteger> acceptedCounts = new ConcurrentHashMap<>();
        List<Future<?>> futures = new ArrayList<>(totalTasks);

        try {
            for (String client : clients) {
                for (String resource : resources) {
                    String mapKey = client + "|" + resource;
                    acceptedCounts.put(mapKey, new AtomicInteger(0));
                    for (int i = 0; i < requestsPerKey; i++) {
                        futures.add(executor.submit(() -> {
                            readyLatch.countDown();
                            try {
                                startLatch.await();
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                            if (limiter.allowRequest(client, resource)) {
                                acceptedCounts.get(mapKey).incrementAndGet();
                            }
                        }));
                    }
                }
            }

            assertTrue(readyLatch.await(5, TimeUnit.SECONDS), "All tasks should be ready");
            startLatch.countDown();

            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        assertEquals(keyCount, acceptedCounts.size());
        acceptedCounts.forEach((key, count) ->
                assertEquals(expectedAcceptedPerKey, count.get(),
                        "Key " + key + " must allow strictly " + expectedAcceptedPerKey + " requests"));
    }

    private int runConcurrentBurst(int threadCount, RequestAction action) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch readyLatch = new CountDownLatch(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        AtomicInteger acceptedCount = new AtomicInteger(0);
        List<Future<?>> futures = new ArrayList<>(threadCount);

        try {
            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (action.execute()) {
                        acceptedCount.incrementAndGet();
                    }
                }));
            }

            assertTrue(readyLatch.await(5, TimeUnit.SECONDS), "All worker threads should reach start barrier");
            startLatch.countDown();

            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            executor.shutdownNow();
            executor.awaitTermination(5, TimeUnit.SECONDS);
        }

        return acceptedCount.get();
    }

    @FunctionalInterface
    private interface RequestAction {
        boolean execute();
    }
}
