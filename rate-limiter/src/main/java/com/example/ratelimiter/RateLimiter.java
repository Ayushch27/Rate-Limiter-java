package com.example.ratelimiter;

/**
 * Common contract for all rate-limiting algorithms.
 *
 * <p>Callers depend on this abstraction rather than concrete implementations
 * (Dependency Inversion Principle), making it straightforward to swap
 * Sliding Window, Token Bucket, or a future distributed Redis limiter.</p>
 */
public interface RateLimiter {

    /**
     * Determines whether a request from {@code clientId} to {@code resourceId}
     * is permitted and returns rich decision metadata ({@code remaining} quota
     * or {@code retryAfter} delay).
     *
     * @param clientId   non-null, non-blank identifier for the calling client (e.g., user ID, API key, IP)
     * @param resourceId non-null, non-blank identifier for the protected resource (e.g., endpoint path)
     * @return {@link RateLimitResult} describing whether the request was allowed or rejected
     * @throws IllegalArgumentException if {@code clientId} or {@code resourceId} is null or blank
     */
    RateLimitResult tryAcquire(String clientId, String resourceId);

    /**
     * Convenience method returning only whether the request is permitted.
     *
     * @param clientId   non-null, non-blank identifier for the calling client (e.g., user ID, API key, IP)
     * @param resourceId non-null, non-blank identifier for the protected resource (e.g., endpoint path)
     * @return {@code true} if the request is allowed and recorded/charged; {@code false} if rate-limited
     * @throws IllegalArgumentException if {@code clientId} or {@code resourceId} is null or blank
     */
    default boolean allowRequest(String clientId, String resourceId) {
        return tryAcquire(clientId, resourceId).isAllowed();
    }
}
