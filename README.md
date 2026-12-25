# go-autumn-synchronization

A collection of building blocks for synchronizing state between services: a generic
cache abstraction with in-memory and Redis implementations, distributed locking,
and a single-instance periodic task runner.

[![Go Version](https://img.shields.io/badge/go-1.26%2B-blue.svg)](https://golang.org/dl/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Build](https://github.com/Roshick/go-autumn-synchronization/workflows/Build/badge.svg)](https://github.com/Roshick/go-autumn-synchronization/actions)

## Features

- 🗄️ **Generic Cache** - a `Cache[Entity]` interface with in-memory and Redis backends; `GetOrSet` coalesces concurrent loads for each key
- 🔒 **Distributed Locker** - a `Locker` interface with best-effort in-memory and Redis-backed (majority quorum) implementations
- ⏰ **Periodic Single Task** - a task runner that executes a task at a fixed interval across a cluster, coordinated through the same `Coordinator`/`Locker` abstraction
- 🧬 **Generics throughout** - strongly typed cache and locker APIs

## Table of Contents

- [Installation](#installation)
- [Usage](#usage)
  - [Cache](#cache)
  - [Locker](#locker)
  - [Periodic Task](#periodic-task)
- [Migrating from 0.x](#migrating-from-0x)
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

// in-memory (single process)
c := cache.NewMemoryCache[MyEntity]()

// or Redis-backed (shared between processes)
c, err := cache.NewRedisCache[MyEntity](redisURL, redisPassword, "my-cache")
```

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

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request, or open an issue to report bugs or request new features.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.