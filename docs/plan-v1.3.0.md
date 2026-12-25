# go-autumn-synchronization v1.3.0 improvement plan

**Status:** Proposed
**Target:** A minor release after `v1.2.2`
**Goal:** Improve Redis integration, periodic-task usability, and operational safety without requiring existing callers or custom implementations to change.

The work is ordered by priority. Existing constructors and the `Cache`, `Locker`, and `Coordinator` interfaces remain unchanged. New capabilities are exposed through additive constructors, concrete methods, optional interfaces, or runner options; no v2 is intended.

## 1. Redis client injection and lifecycle

**Why:** `NewRedisCache` and `NewRedisLocker` currently build private `rueidis` clients from only a URL and password. Callers cannot configure options such as TLS, database selection, Sentinel/Cluster addresses, or timeouts; separate instances also create separate pools, and callers cannot close the clients created by the library.

**Targets:** `cache/redis.go`, `locker/redis.go`, `README.md`.

**Proposed API:**

```go
func NewRedisCacheWithClient[Entity any](client rueidis.Client, key string) Cache[Entity]
func NewRedisLockerWithClient(client rueidis.Client) (Locker, error)
```

The locker constructor should pass the supplied client through `rueidislock.LockerOption.ClientBuilder`. Keep `NewRedisCache` and `NewRedisLocker` as convenience wrappers that create clients with their existing arguments and behavior.

Add `Close()` methods to the concrete Redis and memory backends, but do not add `Close` to `Cache` or `Locker`. A Redis backend created by an existing constructor owns and closes its client; one created with an injected client leaves that client owned by the caller. Memory backend `Close()` methods are no-ops. The injected Redis locker must likewise avoid closing its caller-owned client when closed; verify this against `rueidislock` lifecycle behavior. Since constructors return interfaces, document the optional caller pattern:

```go
if closer, ok := c.(interface{ Close() }); ok {
	closer.Close()
}
```

`rueidis.Client.Close()` returns no value, so the backend `Close()` methods return nothing as well; there is no failure to propagate.

**Compatibility:** Existing constructors, interfaces, and custom implementations remain valid. Client injection and concrete `Close()` methods are opt-in. Ownership is explicit, so sharing an injected client does not transfer its lifecycle to a cache or locker.

**Tests:** Verify injected clients are used and remain open after backend `Close`; owned clients are closed; repeated `Close` is safe; memory backend `Close` is harmless; and a locker can be created through `ClientBuilder` without closing a caller-owned client.

## 2. Built-in periodic-task coordinator

**Why:** `periodictask.Coordinator` combines a locker with last-run timestamp storage, but the library does not provide an implementation. Applications have to recreate this glue themselves.

**Targets:** New `periodictask/coordinator.go`, `periodictask/interface.go` only if a shared optional capability needs documenting, and `periodictask` tests.

**Proposed API:**

```go
func NewCoordinator(
	l locker.Locker,
	timestamps cache.Cache[time.Time],
	retention time.Duration,
) Coordinator
```

The implementation delegates lock acquisition, reads timestamps from the supplied cache, and stores the current time on update using the requested retention. Use a namespaced cache key for periodic-task timestamps so an application key cannot collide with unrelated cache users. A positive retention means an old timestamp eventually expires and the task becomes eligible to run again; zero or negative retention follows the cache contract and does not expire.

**Compatibility:** This adds a constructor and implementation without changing `Coordinator`, `Locker`, or `Cache`, so existing custom coordinators continue to work. The constructor composes existing interfaces and introduces no import cycle because `cache` does not depend on `periodictask`.

**Tests:** Use `NewMemoryLocker` and `NewMemoryCache[time.Time]` to cover a missing timestamp, successful update/readback, retention behavior, namespaced keys, and delegated lock cancellation/release.

## 3. Periodic runner hardening

**Why:** In `periodictask/single.go`, a task panic can terminate the runner, non-error panic values are not logged, non-positive `RunnerFrequency` can cause a tight loop, a non-positive `TaskTimeout` can make runs fail immediately, lock contenders can block for the full task timeout, and task errors are retried on every tick.

**Targets:** `periodictask/single.go`, `periodictask` tests, `locker/interface.go`, `locker/memory.go`, `locker/redis.go`, the built-in coordinator, and `README.md`.

**Proposed behavior and APIs:**

- Recover around each task attempt, log every panic value with its stack, and continue the runner loop after the failed attempt.
- Normalize non-positive timing fields to the corresponding values from `CreateDefaultConfig()` so zero-value configuration cannot busy-loop or immediately time out. Keep the existing constructor signature.
- Add an optional interface without changing `Locker`:

  ```go
  type TryLocker interface {
      TryObtainLock(ctx context.Context, key string) (context.Context, context.CancelFunc, bool, error)
  }
  ```

  Implement non-blocking acquisition for the memory and Redis lockers. The built-in coordinator should forward this optional capability when its underlying locker supports it. The runner uses it through a type assertion and skips the tick when the lock is held; custom coordinators that do not implement `TryLocker` retain the current blocking behavior.
- Make failure backoff opt-in, with zero meaning the current per-tick retry behavior. **Decision (2026-12-25): add a `FailureBackoff time.Duration` field to `Config`** rather than introducing a functional-options mechanism. Rationale: the config struct with `nil → CreateDefaultConfig()` is the library's only configuration mechanism today (every constructor takes plain arguments, no options pattern exists), and a second mechanism for one field would be inconsistent. The optional-interface pattern used elsewhere in this plan applies to sealed interfaces (`Cache`, `Locker`, `Coordinator`), which do not constrain a library-owned struct. The residual risk — external code constructing `Config` with unkeyed struct literals — is accepted and handled the way the project handled the v1.1.0 source-incompatible cache changes: a "Migrating to v1.3.0" README note stating that unkeyed `Config` literals must switch to keyed literals. All in-repo usages (README example, tests) already use keyed literals. Zero value keeps every existing keyed-literal caller compiling and behaving identically.
- Replace repeated `time.After` allocations with a reusable timer while preserving cancellation and the configured runner frequency.

**Compatibility:** Existing `Locker` and `Coordinator` implementations need not add try-lock support. Existing runner construction remains valid, and backoff is disabled unless requested. Avoid changing the exported `Config` shape if strict source compatibility for unkeyed literals is required.

**Tests:** Verify a panic—including a non-`error` value—does not stop later ticks and is logged with a stack; zero and negative timing values receive defaults; a try-lock contender skips without waiting while legacy coordinators still use blocking acquisition; task and lock contexts are canceled correctly; backoff is honored and canceled promptly; and the timer loop terminates cleanly.

## 4. Production-safe Redis bulk reads

**Why:** `redisCache.Keys` currently runs `KEYS` over the Redis keyspace. `Entries` then issues one `GET` per key, and `Values` builds on `Entries`, creating blocking and chatty operations as the cache grows.

**Targets:** `cache/redis.go`, Redis cache integration tests, and CI configuration only if a Redis service is added.

**Proposed behavior:**

- Implement `Keys` as a cursor-based `SCAN MATCH <escaped-prefix>* COUNT <count>` loop until the cursor returns to zero. Preserve the existing prefix stripping and make sure cache-name glob characters cannot match keys from another namespace.
- Implement `Entries` and `Values` using bounded batches of `MGET` rather than one `GET` per key. Skip values that disappeared between scanning and reading, as the current `Entries` behavior does. Preserve the existing result types and do not promise ordering.
- Treat `SCAN` as a non-snapshot iteration: keys can be added or removed while the scan is in progress. Do not change the public cache interface.

**Compatibility:** `Keys`, `Entries`, and `Values` keep their signatures and returned key/value semantics. The change only replaces their Redis command strategy; callers do not need to migrate.

**Tests:** Extend the opt-in `REDIS_URL` integration coverage to verify multiple scan pages, prefix isolation, large batched reads, and keys expiring or disappearing between `SCAN` and `MGET`. Consider a Redis service in CI so these command paths are exercised continuously.

## 5. Correct the memory-locker documentation

**Why:** The README calls `NewMemoryLocker` “non-blocking,” but `ObtainLock` waits for the current holder to release the key or for the caller's context to end.

**Targets:** `README.md` locker section.

**Change:** Say that acquisition waits until the lock is free or the context is canceled, and clarify that cancellation returns an error without acquiring the lock.

**Compatibility:** Documentation-only; no behavior or API changes.

**Tests:** No code test is needed; verify the wording matches `locker/memory.go` and its cancellation tests.

## 6. Resilient fallback cache for Redis outages

**Why:** When Redis becomes unreachable or slows down, `redisCache` calls block until the underlying client fails or the caller's context expires, and then the operation fails for the caller. Applications that use the cache as a coordination or performance aid should not turn a Redis outage into user-facing request failures. Every application currently solves this by wrapping `Cache[Entity]` in hand-rolled fallback logic, which duplicates the same timeout, cooldown, and degradation bookkeeping.

**Targets:** New `cache/fallback.go` and `cache` tests; `README.md`.

**Proposed API:**

```go
type FallbackOptions struct {
	OperationTimeout time.Duration
	Cooldown         time.Duration
}

func NewFallbackCache[Entity any](
	name string,
	newPrimary func() (Cache[Entity], error),
	fallback Cache[Entity],
	opts FallbackOptions,
) Cache[Entity]
```

The result is a `Cache[Entity]` that routes every operation to the primary backend with a per-call timeout (`OperationTimeout`). On timeout or error the operation is served from the in-process `fallback` cache (typically `NewMemoryCache`), and the primary is marked unavailable for `Cooldown` so subsequent calls do not pay the timeout penalty. During cooldown, calls go straight to the fallback. The primary connects lazily, so constructing the wrapper never blocks or fails when Redis is down, and it is retried when the cooldown elapses. Caller-context cancellation must propagate rather than being counted as a primary failure.

The design is a port of the hand-rolled `resilientcache.FallbackCache` in `manifest-maestro` (the consumer this section abstracts), keeping its proven behaviors: `Remove` clears the fallback as well (entries may live in either cache), the primary connects outside the wrapper's lock so concurrent calls are served from the fallback instead of queuing behind a connection attempt, and "degraded" is a sticky state cleared on the next successful primary operation, independent of the cooldown window. The library version additionally treats a non-positive `OperationTimeout` as "no timeout wrapper" and exposes observability via the optional `DegradedCache` interface instead of a concrete return type.

Because constructors return `Cache[Entity]`, expose observability through an optional interface, consistent with the pattern in section 3:

```go
type DegradedCache interface {
	Degraded() bool
}
```

Implement `Degraded` on the concrete wrapper so applications can log or export metric state; the `Cache` interface is unchanged.

**Compatibility:** Fully additive. No existing constructor, interface, or behavior changes; the wrapper composes existing `Cache` implementations and works with any caller-supplied pair (for example, a Redis primary and a memory fallback). Callers that do not use it are unaffected.

**Tests:** Verify operations are served from the primary when healthy; a hanging primary times out and falls back within `OperationTimeout`; errors during cooldown skip the primary and are served from the fallback; the primary is retried after the cooldown; lazy construction succeeds with an unreachable primary; caller cancellation propagates without degrading; and `Degraded` reflects the current state.

## Deliberately unchanged

- **The eight-method `Cache` interface:** Do not split or otherwise change it; requiring changes from custom implementers would be source-incompatible.
- **JSON storage:** Keep JSON round-tripping and its copy semantics. `[]byte` incurs base64 expansion and encoding cost, but a raw-bytes codec should be considered only if profiling demonstrates that it is material; changing the default format could alter stored values and backend behavior.
- **`go-autumn-logging`:** Keep the existing logging dependency and conventions; replacing it is unrelated to these improvements.

## Suggested pull-request split

1. Redis client injection and lifecycle (`Close`).
2. Built-in coordinator and periodic-runner hardening.
3. Redis bulk reads and the memory-locker README correction.
4. Resilient fallback cache.

Each pull request should preserve the existing public interfaces and constructors, include the tests described above, and target a minor release. The `Config.FailureBackoff` source-compatibility choice is resolved: a `Config` field, with the unkeyed-literal caveat documented in a v1.3.0 migration note (see section 3).