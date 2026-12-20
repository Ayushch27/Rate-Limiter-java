# Thread-Safe Rate Limiter in Java 17

A clean, production-oriented, zero-runtime-dependency **Rate Limiter** built with Core Java 17, OOP/SOLID principles, Maven, and JUnit 5.

It implements two industry-standard algorithms with independent per-`(client, resource)` state tracking, deterministic time injection via `java.time.Clock`, and fine-grained per-key thread safety:

1. **Sliding Window Log Rate Limiter** (`synchronized` + `ArrayDeque`)
2. **Token Bucket Rate Limiter** (`ReentrantLock` + continuous fractional refill)

---

## Table of Contents

1. [What Is Rate Limiting?](#1-what-is-rate-limiting)
2. [Why Rate Limiting Is Needed](#2-why-rate-limiting-is-needed)
3. [Algorithms Explained](#3-algorithms-explained)
4. [Algorithm Comparison](#4-algorithm-comparison)
5. [Architecture Diagram](#5-architecture-diagram)
6. [Project Structure](#6-project-structure)
7. [Class Responsibilities](#7-class-responsibilities)
8. [Java Concurrency Concepts Used](#8-java-concurrency-concepts-used)
9. [Time and Space Complexity](#9-time-and-space-complexity)
10. [How to Compile, Run, and Test](#10-how-to-compile-run-and-test)
11. [Sample Input and Output](#11-sample-input-and-output)
12. [Real-World Backend Use Cases](#12-real-world-backend-use-cases)
13. [Limitations of Single-JVM Rate Limiting](#13-limitations-of-single-jvm-rate-limiting)
14. [Introducing Redis for Distributed Rate Limiting](#14-introducing-redis-for-distributed-rate-limiting)

---

## 1. What Is Rate Limiting?

**Rate limiting** is a defensive traffic-control technique that restricts how many requests a client (identified by user ID, API key, IP address, etc.) can make to a resource (such as `/api/orders` or `/api/login`) within a given time period.

When a client exceeds its quota, the server immediately rejects the excess request — typically returning **HTTP `429 Too Many Requests`** (optionally with a `Retry-After` header).

---

## 2. Why Rate Limiting Is Needed

- **Prevent abuse & DoS attacks:** Stops malicious bots or misbehaving scripts from overwhelming CPU, memory, or database connections.
- **Ensure fair usage:** Prevents one "noisy neighbor" client from degrading latency for everyone else.
- **Control infrastructure costs:** Protects expensive downstream calls (LLMs, payment gateways, SMS/email APIs, database scans).
- **Maintain reliability & SLAs:** Smooths out sudden traffic spikes so services degrade gracefully instead of crashing.

---

## 3. Algorithms Explained

### 3.1 Sliding Window Log Rate Limiter

Tracks the exact timestamp of every **accepted** request in a rolling interval `(now - windowSize, now]`.

How each request is processed:
1. Read `now = clock.instant()` **inside** the per-key lock.
2. Compute `windowStart = now.minus(windowSize)`.
3. Evict all timestamps from the front of the `ArrayDeque` where `timestamp <= windowStart`.
4. If `deque.size() < maxRequests`, append `now` to the tail and return `true`.
5. Otherwise, return `false` without adding a timestamp.

**Dry Run (`maxRequests = 3`, `windowSize = 10s`):**

| Time | Action | `windowStart` | Evicted | Queue After | Result |
|------|--------|---------------|---------|-------------|--------|
| `t = 0s` | Request 1 | `-10s` | none | `[0]` | ALLOWED |
| `t = 4s` | Request 2 | `-6s` | none | `[0, 4]` | ALLOWED |
| `t = 8s` | Request 3 | `-2s` | none | `[0, 4, 8]` | ALLOWED |
| `t = 9s` | Request 4 | `-1s` | none | `[0, 4, 8]` | REJECTED (size = 3) |
| `t = 10s` | Request 5 | `0s` | `0` | `[4, 8, 10]` | ALLOWED (0 expired) |
| `t = 14s` | Request 6 | `4s` | `4` | `[8, 10, 14]` | ALLOWED (4 expired) |

Key insight: Rejected requests are **not** stored, so spamming blocked requests never penalizes a client beyond their real accepted requests.

### 3.2 Token Bucket Rate Limiter

Models a bucket with a fixed maximum **capacity** that refills **continuously** at `refillRatePerSecond` tokens per second.

How each request is processed:
1. Read `now = clock.instant()` **inside** the per-key `ReentrantLock`.
2. Calculate `elapsedSeconds` since `lastRefillTimestamp` (if `now > lastRefillTimestamp`).
3. Refill lazily: `availableTokens = Math.min(capacity, availableTokens + elapsedSeconds * refillRatePerSecond)`.
4. If `availableTokens + EPSILON >= 1.0`, subtract `1.0` (clamped at `0.0`) and return `true`.
5. Otherwise, leave `availableTokens` intact and return `false`.

**Dry Run (`capacity = 3.0`, `refillRatePerSecond = 0.5` tokens/sec):**

| Time | Elapsed | Refill Added | Tokens Before | Action | Tokens After | Result |
|------|---------|--------------|---------------|--------|--------------|--------|
| `t = 0s` | 0s | 0.0 | 3.0 | Req 1 | 2.0 | ALLOWED |
| `t = 0s` | 0s | 0.0 | 2.0 | Req 2 | 1.0 | ALLOWED |
| `t = 0s` | 0s | 0.0 | 1.0 | Req 3 | 0.0 | ALLOWED |
| `t = 0s` | 0s | 0.0 | 0.0 | Req 4 | 0.0 | REJECTED |
| `t = 1s` | +1s | +0.5 | 0.5 | Req 5 | 0.5 | REJECTED (fractional preserved) |
| `t = 2s` | +1s | +0.5 | 1.0 | Req 6 | 0.0 | ALLOWED |
| `t = 100s` | +98s | +49.0 (capped) | 3.0 | Req 7 | 2.0 | ALLOWED (never exceeds capacity) |

Why **lazy refill**? Instead of spawning a background scheduler thread for every user (which doesn't scale to millions of users), we compute the exact tokens earned only when a request actually arrives.

---

## 4. Algorithm Comparison

| Feature | Sliding Window Log | Token Bucket |
|---------|-------------------|--------------|
| Accuracy | Exact rolling window (no fixed-window boundary burst bug) | Smooth average rate with controlled burst |
| Burst Handling | Allows up to `maxRequests` anywhere inside `windowSize` | Allows immediate burst up to `capacity`, then refills steadily |
| Memory per Key | `O(maxRequests)` timestamps in `ArrayDeque` | `O(1)` (`double` + `Instant` + `ReentrantLock`) |
| CPU per Request | `O(1)` amortized (each timestamp added once, evicted once) | `O(1)` strict |
| Locking Used in This Repo | Intrinsic lock (`synchronized`) on `SlidingWindowState` | Explicit `ReentrantLock` on `TokenBucketState` |
| Best For | Strict compliance quotas (e.g., max 5 OTPs per 10 min) | General APIs that should absorb brief legitimate bursts |

---

## 5. Architecture Diagram

```mermaid
classDiagram
    class RateLimiter {
        <<interface>>
        +tryAcquire(clientId, resourceId) RateLimitResult
        +allowRequest(clientId, resourceId) boolean
    }

    class RateLimitResult {
        -final boolean allowed
        -final long remaining
        -final Duration retryAfter
        +allowed(remaining)$ RateLimitResult
        +rejected(retryAfter)$ RateLimitResult
    }

    class RateLimiterFactory {
        <<utility>>
        +createSlidingWindow(maxRequests, windowSize) RateLimiter
        +createSlidingWindow(maxRequests, windowSize, clock) RateLimiter
        +createTokenBucket(capacity, refillRatePerSecond) RateLimiter
        +createTokenBucket(capacity, refillRatePerSecond, clock) RateLimiter
    }

    class ClientResourceKey {
        -final String clientId
        -final String resourceId
        +equals(Object) boolean
        +hashCode() int
    }

    class SlidingWindowRateLimiter {
        -final int maxRequests
        -final Duration windowSize
        -final Clock clock
        -final ConcurrentHashMap~ClientResourceKey, SlidingWindowState~ clientWindows
        +allowRequest(clientId, resourceId) boolean
    }

    class SlidingWindowState {
        -final Deque~Instant~ requestTimestamps
        +tryAcquire(clock, maxRequests, windowSize) boolean
        +getCurrentRequestCount() int
    }

    class TokenBucketRateLimiter {
        -final double capacity
        -final double refillRatePerSecond
        -final Clock clock
        -final ConcurrentHashMap~ClientResourceKey, TokenBucketState~ clientBuckets
        +allowRequest(clientId, resourceId) boolean
    }

    class TokenBucketState {
        -final ReentrantLock lock
        -final double capacity
        -final double refillRatePerSecond
        -double availableTokens
        -Instant lastRefillTimestamp
        +tryAcquire(clock) boolean
        +getAvailableTokens(clock) double
    }

    RateLimiter <|.. SlidingWindowRateLimiter
    RateLimiter <|.. TokenBucketRateLimiter
    RateLimiter ..> RateLimitResult : returns
    RateLimiterFactory ..> RateLimiter : creates
    SlidingWindowRateLimiter *-- ClientResourceKey
    SlidingWindowRateLimiter *-- SlidingWindowState
    TokenBucketRateLimiter *-- ClientResourceKey
    TokenBucketRateLimiter *-- TokenBucketState
```

**Request Flow:**

```mermaid
flowchart LR
    C["Incoming Request\n(clientId, resourceId)"] --> F["RateLimiter.allowRequest()"]
    F --> K["Build immutable\nClientResourceKey"]
    K --> M["ConcurrentHashMap.computeIfAbsent()\n(atomic per-key state lookup)"]
    M --> L["Acquire Per-Key Lock\n(synchronized / ReentrantLock)"]
    L --> U["Read Clock -> Evict / Refill ->\nCheck & Update Atomically"]
    U -->|Allowed| A["Return true (200 OK)"]
    U -->|Denied| R["Return false (429 Too Many Requests)"]
```

---

## 6. Project Structure

```text
LICENSE
README.md
rate-limiter/
├── .gitignore
├── pom.xml
└── src/
    ├── main/
    │   └── java/
    │       └── com/example/ratelimiter/
    │           ├── RateLimiter.java
    │           ├── RateLimitResult.java
    │           ├── ClientResourceKey.java
    │           ├── SlidingWindowState.java
    │           ├── SlidingWindowRateLimiter.java
    │           ├── TokenBucketState.java
    │           ├── TokenBucketRateLimiter.java
    │           ├── RateLimiterFactory.java
    │           └── Main.java
    └── test/
        └── java/
            └── com/example/ratelimiter/
                ├── MutableClock.java
                ├── SlidingWindowRateLimiterTest.java
                ├── TokenBucketRateLimiterTest.java
                └── RateLimiterConcurrencyTest.java
```

---

## 7. Class Responsibilities

- **`RateLimiter`**: Public interface defining `tryAcquire(String clientId, String resourceId)` (returning `RateLimitResult`) and a backwards-compatible default `allowRequest(...)` boolean helper so callers depend on abstractions (DIP).
- **`RateLimitResult`**: Immutable decision object carrying `allowed`, `remaining` quota, and exact `retryAfter` duration for populating HTTP `X-RateLimit-Remaining` and `Retry-After` headers.
- **`ClientResourceKey`**: Immutable composite map key combining `clientId` and `resourceId` with null/blank validation and proper `equals()`/`hashCode()`.
- **`SlidingWindowState`**: Encapsulates the per-key `ArrayDeque<Instant>` and performs atomic read-clock, evict-expired, check, append, and `retryAfter` calculation using `synchronized`.
- **`SlidingWindowRateLimiter`**: Manages shared state in a `ConcurrentHashMap<ClientResourceKey, SlidingWindowState>`, validates config, coordinates per-key lookups, and provides lossless atomic `evictIdleKeys()`.
- **`TokenBucketState`**: Encapsulates per-key token count, last refill timestamp, and `ReentrantLock`; handles lazy continuous refill, capacity clamping, fractional accumulation (`EPSILON = 1e-12`), `retryAfter` calculation, and backward clock skew protection.
- **`TokenBucketRateLimiter`**: Manages shared state in a `ConcurrentHashMap<ClientResourceKey, TokenBucketState>`, validates config (rejecting `< 1.0`, `NaN`, `Infinity`, and non-positive refill rates), and provides lossless atomic `evictIdleKeys()`.
- **`RateLimiterFactory`**: Static factory hiding concrete class instantiation from callers.
- **`Main`**: Runnable CLI demo exercising both algorithms, key isolation, window expiration, and token replenishment.
- **`MutableClock`** *(test utility)*: Thread-safe injectable `Clock` allowing deterministic time advancement with zero `Thread.sleep()` in unit and concurrency tests.

---

## 8. Java Concurrency Concepts Used

1. **`ConcurrentHashMap.computeIfAbsent`**: Guarantees atomically that only **one** state object is created per `(client, resource)` key, even when 60 threads arrive simultaneously for a brand-new key.
2. **Fine-Grained Per-Key Locking**: Instead of one giant global lock (which serializes all users), each `SlidingWindowState` and `TokenBucketState` owns its own lock. Requests for `alice|/orders` never block `bob|/orders` or `alice|/profile`.
3. **Intrinsic Locks (`synchronized`) vs `ReentrantLock`**:
   - `SlidingWindowState` uses `synchronized` for concise, automatic monitor locking.
   - `TokenBucketState` uses `ReentrantLock` with `try / finally { lock.unlock(); }` to demonstrate explicit lock control (and makes future extensions like `tryLock(timeout)` easy).
4. **Reading `clock.instant()` Inside the Lock**: Prevents out-of-order timestamp insertion under contention (Thread A reads `t=10`, gets preempted, Thread B inserts `t=11`, Thread A inserts `t=10`).
5. **Immutability (`ClientResourceKey`)**: `final` class with `final` `String` fields means keys can be safely shared across threads with zero synchronization and stable hash codes.
6. **Test Synchronization (`CountDownLatch`, `ExecutorService`, `AtomicInteger`)**: Coordinates all worker threads to fire at the exact same instant to expose race conditions.

---

## 9. Time and Space Complexity

| Operation / Metric | Sliding Window Log | Token Bucket |
|--------------------|-------------------|--------------|
| `allowRequest()` Time | **O(1) amortized** (worst-case O(k) during bulk expiration, where each timestamp is added and removed at most once) | **O(1)** strict |
| Space per `(client, resource)` | **O(maxRequests)** | **O(1)** |
| Total Space (K active keys) | **O(K × maxRequests)** | **O(K)** |

---

## 10. How to Compile, Run, and Test

### Using Maven (Recommended)

```bash
cd rate-limiter

# Compile and run all JUnit 5 tests
mvn test

# Run the demonstration program
mvn compile exec:java
```

### Using JDK 17 Directly (without Maven on PATH)

```powershell
# Compile main sources
javac --release 17 -encoding UTF-8 -d target/classes src/main/java/com/example/ratelimiter/*.java

# Run demo
java -cp target/classes com.example.ratelimiter.Main
```

---

## 11. Sample Input and Output

Output captured from executing `com.example.ratelimiter.Main` on JDK 17.0.15:

```text
=== Sliding Window Rate Limiter (3 req / 1 second) ===
user-alice  /api/orders   req #1 -> ALLOWED (remaining=2)
user-alice  /api/orders   req #2 -> ALLOWED (remaining=1)
user-alice  /api/orders   req #3 -> ALLOWED (remaining=0)
user-alice  /api/orders   req #4 -> REJECTED 429 (retryAfter=955ms)
user-alice  /api/orders   req #5 -> REJECTED 429 (retryAfter=955ms)
user-bob    /api/orders   req #1 -> ALLOWED (remaining=2)
user-alice  /api/profile  req #1 -> ALLOWED (remaining=2)
Tracked keys before expiration: 3
Waiting 1.05s for the rolling window to expire...
Evicted 3 idle keys (remaining tracked: 0)
user-alice  /api/orders   after window -> ALLOWED (remaining=2)

=== Token Bucket Rate Limiter (capacity=3, refill=2 tokens/sec) ===
user-alice  /api/search   req #1 -> ALLOWED (remaining=2)
user-alice  /api/search   req #2 -> ALLOWED (remaining=1)
user-alice  /api/search   req #3 -> ALLOWED (remaining=0)
user-alice  /api/search   req #4 -> REJECTED 429 (retryAfter=497ms)
user-alice  /api/search   req #5 -> REJECTED 429 (retryAfter=497ms)
Waiting 550ms (~1.1 tokens should refill)...
user-alice  /api/search   after 550ms #1 -> ALLOWED (remaining=0)
user-alice  /api/search   after 550ms #2 -> REJECTED 429 (retryAfter=439ms)
```

JUnit 5 test execution summary (all 28 tests across 3 test classes):

```text
Test run finished after 436 ms
[        28 tests found           ]
[        28 tests started         ]
[        28 tests successful      ]
[         0 tests failed          ]
```

---

## 12. Real-World Backend Use Cases

- **API Gateways** (Kong, Envoy, AWS API Gateway) enforcing per-API-key tier limits (free vs. pro).
- **Authentication & OTP Endpoints** blocking brute-force password guessing and SMS pumping.
- **E-Commerce Flash Sales & Checkout** smoothing traffic spikes so databases stay responsive.
- **Third-Party Integrations** respecting external vendor quotas (Stripe, Twilio, GitHub, AI model APIs).
- **Multi-Tenant SaaS** guaranteeing resource isolation across customers.

---

## 13. Limitations of Single-JVM Rate Limiting

1. **No horizontal sharing:** If your service runs behind a load balancer on 5 JVM instances with a limit of `10 req/min`, a client routed across all 5 pods could actually send `50 req/min`.
2. **State lost on restart:** All in-memory maps reset whenever a pod restarts or deploys.
3. **Memory growth between sweeps:** Calling `evictIdleKeys()` periodically (e.g., via a `ScheduledExecutorService`) reclaims idle expired windows and full buckets losslessly, though very high-cardinality DDoS traffic can still spike memory between sweeps.
4. **Clock skew:** `Clock.systemUTC()` can jump slightly forward or backward on NTP sync (mitigated here with monotonic guards, though production single-node systems often prefer `System.nanoTime()`).

---

## 14. Introducing Redis for Distributed Rate Limiting

To enforce a single global limit across multiple backend instances, move the per-`(client, resource)` state out of JVM memory into **Redis** and execute the check-and-update atomically using a **Lua script** (Redis executes Lua scripts atomically on a single thread, preventing race conditions across all app servers):

- **Sliding Window Log in Redis:** Store timestamps in a **Sorted Set (`ZSET`)** keyed by `rl:sw:{clientId}:{resourceId}`. In one Lua script:
  1. `ZREMRANGEBYSCORE key -inf (now - windowMs)`
  2. `ZCARD key`
  3. If `< maxRequests`, `ZADD key now uniqueMember` and `PEXPIRE key windowMs`, return `1`.
  4. Else return `0`.
- **Token Bucket in Redis:** Store `{tokens, last_refill_ms}` in a **Hash (`HMSET`)** keyed by `rl:tb:{clientId}:{resourceId}`. One Lua script computes elapsed refill, checks `>= 1`, updates balance + timestamp atomically, and sets `PEXPIRE` so idle keys automatically free memory.
- **Architecture fit:** Simply implement a `RedisRateLimiter implements RateLimiter` class — callers using the `RateLimiter` interface do not need to change!
- **Resilience:** Wrap Redis calls with short timeouts and choose a clear failure policy (**fail-open** to keep APIs available vs. **fail-closed** for sensitive endpoints like payments/login).
