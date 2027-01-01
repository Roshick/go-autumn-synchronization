# go-autumn-synchronization

A collection of building blocks for synchronizing state between services: a generic
cache abstraction with in-memory and Redis implementations, distributed locking,
and a single-instance periodic task runner.

[![Go Version](https://img.shields.io/badge/go-1.26%2B-blue.svg)](https://golang.org/dl/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Build](https://github.com/Roshick/go-autumn-synchronization/actions/workflows/build.yaml/badge.svg)](https://github.com/Roshick/go-autumn-synchronization/actions/workflows/build.yaml)

## Features

- 🗄️ **Generic Cache** - a `Cache[Entity]` interface with in-memory (copying and native variants) and Redis backends; `GetOrSet` coalesces concurrent loads for each key
- 🛟 **Fallback Cache** - serve operations from an in-process cache when a Redis backend is slow or unreachable
- 🔒 **Distributed Locker** - a `Locker` interface with best-effort in-memory and Redis-backed (majority quorum) implementations, plus optional non-blocking `TryLocker`
- ⏰ **Periodic Single Task** - a task runner that executes a task at a fixed interval across a cluster, with a built-in coordinator
- 🧬 **Generics throughout** - strongly typed cache and locker APIs

## Table of Contents

- [Installation](#installation)
- [Usage](#usage)
  - [Cache](#cache)
  - [Locker](#locker)
  - [Periodic Task](#periodic-task)
- [Migrating from 0.x](#migrating-from-0x)
- [Migrating to v1.1.0](#migrating-to-v110)
- [Migrating to v1.3.0](#migrating-to-v130)
- [Contributing](#contributing)
- [License](#license)

## Installation

```sh
go get github.com/Roshick/go-autumn-synchronization
```

## Usage

### Cache

The `cache` package defines a generic key/value cache with `GetOrSet`, entries,
bulk reads, retention-aware writes and removal:

```go
import "github.com/Roshick/go-autumn-synchronization/cache"

// in-memory (single process), copies values via JSON on every access
c := cache.NewMemoryCache[MyEntity]()

// in-memory (single process), stores values as they are (values must be
// immutable by contract, see the nativeCache documentation)
c := cache.NewNativeCache[MyEntity]()

// or Redis-backed (shared between processes)
c, err := cache.NewRedisCache[MyEntity](redisURL, redisPassword, "my-cache")
```

`NewMemoryCache` marshals values to JSON on `Set` and unmarshals them on every
read, so each caller receives a private copy and mutation is always safe.
Plain `[]byte` values are an exception: they are stored as raw bytes and copied
with `slices.Clone` instead of paying the base64 JSON round trip, which keeps
large payloads (chart tarballs, archives, blobs) cheap on the warm path while
preserving the same copy-per-access isolation.
`NewNativeCache` skips that round trip and hands out the stored value itself,
which is significantly faster for large values (e.g. multi-megabyte payloads)
but requires callers to treat cached values as immutable: reference fields
such as maps, slices and pointers are shared with the cache. Use it only when
you control every writer, e.g. for lookup structures built once and only read
afterwards.

Both backends honor a positive retention passed to `Set` or `GetOrSet`; a zero
or negative retention stores the value without expiry. Writing a key again
replaces its retention. The in-memory cache expires entries lazily, without a
background goroutine: expired entries are never returned, are removed when
accessed, and unread expired entries are cleaned up by occasional sweeps during
writes.

`GetOrSet` is available directly on both built-in backends. It returns a cached
value when present; otherwise, it calls the loader, stores the result, and
returns it. Concurrent misses for the same key in one cache instance share one
loader call:

```go
entity, err := c.GetOrSet(ctx, "key1",
	func(ctx context.Context) (MyEntity, error) {
		return loadFromSomewhere(ctx)
	},
	time.Hour, // retention for the stored value
)
```

Loader errors and recovered loader panics are returned and are not cached. A
caller waiting on another call's load may return when its own context is
canceled. The context belonging to the caller that starts the shared load is
passed to the loader; canceling it cancels that load for all waiters.
Deduplication is local to one cache instance, not shared across processes, even
when using Redis.

#### Client injection and lifecycle

`NewRedisCache` creates its own `rueidis` client. Use `NewRedisCacheWithClient`
to pass a pre-configured client (TLS, database selection, Sentinel or Cluster
addresses, timeouts) or to share one client across caches:

```go
client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{redisURL}})
if err != nil {
	return err
}
c := cache.NewRedisCacheWithClient[MyEntity](client, "my-cache")
```

The caller keeps ownership of an injected client: `Close` on a cache built with
`NewRedisCacheWithClient` leaves it open, while a cache built with
`NewRedisCache` closes the client it created. Both `Close` calls are safe to
repeat. Because the constructors return the `Cache` interface, reach `Close`
through the optional pattern:

```go
if closer, ok := c.(interface{ Close() }); ok {
	closer.Close()
}
```

#### Fallback cache

`NewFallbackCache` wraps a primary backend with an in-process fallback so that a
slow or unreachable Redis degrades instead of failing calls. The primary
connects lazily, so the application starts even when Redis is down:

```go
c := cache.NewFallbackCache(
	"my-cache",
	func() (cache.Cache[MyEntity], error) {
		return cache.NewRedisCache[MyEntity](redisURL, redisPassword, "my-cache")
	},
	cache.NewMemoryCache[MyEntity](), // in-process fallback
	cache.FallbackOptions{
		OperationTimeout: 200 * time.Millisecond, // per-call bound on the primary
		Cooldown:         30 * time.Second,       // skip a failing primary this long
	},
)

if degraded, ok := c.(cache.DegradedCache); ok {
	// degraded.Degraded() reports whether calls are currently served
	// from the fallback
	_ = degraded
}
```

Operations time out or fail on the primary are served from the fallback and
retry the primary after the cooldown. Cancellation of the caller's context
propagates to the caller and does not degrade the cache.

The Redis backend lists keys with `SCAN` in batches and fetches entries with
batched `MGET` commands, so bulk reads do not block Redis with `KEYS` or issue
one round-trip per entry.

### Locker

The `locker` package provides mutual exclusion primitives for applications and
the periodic task runner:

```go
import "github.com/Roshick/go-autumn-synchronization/locker"

// best effort, single process
l := locker.NewMemoryLocker()

// Redis-based, requires a majority of 2 lock holders
l, err := locker.NewRedisLocker(redisURL, redisPassword)

ctx, cancel, err := l.ObtainLock(ctx, "my-key")
defer cancel()
```

Note that `NewMemoryLocker` is single-process only. `ObtainLock` blocks until
the lock is obtained or the context is done, in which case the lock is not
held. To attempt an acquisition without blocking, use the optional
`locker.TryLocker` interface:

```go
if tryLocker, ok := l.(locker.TryLocker); ok {
	lockCtx, cancel, acquired, err := tryLocker.TryObtainLock(ctx, "my-key")
	// acquired is false without an error when the lock is held elsewhere
}
```

Both built-in lockers implement `TryLocker`; `NewMemoryLocker` makes a single
acquisition attempt and `NewRedisLocker` uses the underlying `rueidislock`
try-lock. Like the caches, the lockers accept an injected client via
`NewRedisLockerWithClient` and offer an idempotent `Close` (see the cache
section for the optional `Close` pattern).

### Periodic Task

`PeriodicSingleTaskRunner` runs a task on an interval, so that in a multi-process
deployment only one instance actually performs the work:

```go
import (
	"time"

	"github.com/Roshick/go-autumn-synchronization/periodictask"
)

config := periodictask.Config{
	TaskInterval:    60 * time.Minute,
	TaskTimeout:     10 * time.Minute,
	RunnerFrequency: 10 * time.Second,
}

runner := periodictask.NewSingleTaskRunner(
	ctx,
	"my-periodic-task",
	func(ctx context.Context) error {
		// the actual work, executed at most once per TaskInterval cluster-wide
		return nil
	},
	myCoordinator, // a locker.Locker plus last-run-timestamp storage
	&config,
)
<-runner.Done() // closed when the runner terminates
```

v1.3.0 ships a built-in coordinator that combines a locker with a timestamp
cache, so callers no longer wire those pieces together:

```go
redisLocker, err := locker.NewRedisLocker(redisURL, redisPassword)
if err != nil {
	return err
}
timestamps := cache.NewMemoryCache[time.Time]()

coordinator := periodictask.NewCoordinator(redisLocker, timestamps, 48*time.Hour)
runner := periodictask.NewSingleTaskRunner(ctx, "my-periodic-task", task, coordinator, &config)
```

Invalid `Config` values (non-positive durations) are normalized to defaults.
Set `FailureBackoff` to rate-limit retries after task failures; the zero value
keeps retrying on every tick:

```go
config := periodictask.Config{
	TaskInterval:    60 * time.Minute,
	TaskTimeout:     10 * time.Minute,
	RunnerFrequency: 10 * time.Second,
	FailureBackoff:  5 * time.Minute, // wait this long after a failed run
}
```

The runner skips ticks while the lock is held elsewhere, recovers from panics
in the task function (the panic is logged with a stack trace and reported as
an error), and reuses a single timer instead of allocating one per tick.

## Migrating from 0.x

v1.0.0 is a breaking release. Changes from 0.x:

- **Module path**: renamed to `github.com/Roshick/go-autumn-synchronization`
  (with a `z`), matching the repository name. The old
  `github.com/Roshick/go-autumn-synchronisation` path (with an `s`) only
  worked via a GitHub redirect and is no longer the module path.
- **Package layout**: all packages moved out of `pkg/`. Import
  `github.com/Roshick/go-autumn-synchronization/cache` instead of
  `.../pkg/cache` (same for `locker` and `periodictask`).
- **Context**: the deprecated `golang.org/x/net/context` import has been replaced
  with the standard library `context` everywhere. `golang.org/x/net` is no longer
  a direct dependency.

## Migrating to v1.1.0

v1.1.0 includes two source-incompatible cache changes:

- **Cache implementations**: `Cache[Entity]` now requires `GetOrSet`. Add the
  method to any custom cache implementations. The built-in memory and Redis
  implementations provide it directly; replace the pre-release `SingleflightCache`
  wrapper with direct calls to `GetOrSet`.
- **Cached repository**: the `cachedrepository` package has been removed. Migrate
  callers away from its repository, processor and hooks APIs before upgrading.

## Migrating to v1.3.0

v1.3.0 is fully additive apart from one source-incompatible edge case:

- **`periodictask.Config`**: the new `FailureBackoff` field means positional
  (unkeyed) struct literals like
  `periodictask.Config{time.Hour, 10 * time.Minute, 10 * time.Second}` no longer
  compile. Use keyed literals, which is the existing convention throughout this
  README and the tests. Zero `FailureBackoff` keeps the v1.2 behavior of
  retrying on every tick.

Everything else is opt-in: injected Redis clients
(`NewRedisCacheWithClient`, `NewRedisLockerWithClient`), the `Close` methods,
the optional `locker.TryLocker` interface, the built-in
`periodictask.NewCoordinator`, and the `cache.NewFallbackCache` wrapper.

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request, or open an issue to report bugs or request new features.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.