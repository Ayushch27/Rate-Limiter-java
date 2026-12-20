package com.example.ratelimiter;

import java.util.Objects;

/**
 * Immutable composite key identifying a unique (client, resource) pair.
 *
 * <p>Used as the key inside {@link java.util.concurrent.ConcurrentHashMap} so that
 * every client receives independent rate-limit tracking for each resource.</p>
 *
 * <p>Note: Implemented as an explicit {@code final} class rather than a Java 17
 * {@code record} to clearly demonstrate immutability, {@code equals()}, and
 * {@code hashCode()} contracts required for hash-based maps.</p>
 */
public final class ClientResourceKey {

    private final String clientId;
    private final String resourceId;

    public ClientResourceKey(String clientId, String resourceId) {
        if (clientId == null || clientId.isBlank()) {
            throw new IllegalArgumentException("clientId must not be null or blank");
        }
        if (resourceId == null || resourceId.isBlank()) {
            throw new IllegalArgumentException("resourceId must not be null or blank");
        }
        this.clientId = clientId;
        this.resourceId = resourceId;
    }

    public String getClientId() {
        return clientId;
    }

    public String getResourceId() {
        return resourceId;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ClientResourceKey other)) {
            return false;
        }
        return clientId.equals(other.clientId) && resourceId.equals(other.resourceId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(clientId, resourceId);
    }

    @Override
    public String toString() {
        return "ClientResourceKey{clientId='" + clientId + "', resourceId='" + resourceId + "'}";
    }
}
