package com.example.ratelimiter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Deterministic, thread-safe {@link Clock} implementation for unit tests.
 *
 * <p>Allows tests to advance (or step backward) in time without calling
 * {@code Thread.sleep()}, keeping tests fast, repeatable, and exact to the
 * nanosecond.</p>
 */
final class MutableClock extends Clock {

    private final AtomicReference<Instant> currentInstant;
    private final ZoneId zone;

    MutableClock(Instant initialInstant) {
        this(initialInstant, ZoneOffset.UTC);
    }

    MutableClock(Instant initialInstant, ZoneId zone) {
        this.currentInstant = new AtomicReference<>(initialInstant);
        this.zone = zone;
    }

    void advanceBy(Duration duration) {
        currentInstant.updateAndGet(instant -> instant.plus(duration));
    }

    void setInstant(Instant newInstant) {
        currentInstant.set(newInstant);
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return new MutableClock(currentInstant.get(), zone);
    }

    @Override
    public Instant instant() {
        return currentInstant.get();
    }
}
