# go-autumn-synchronization

A collection of building blocks for synchronizing state between services: a generic
cache abstraction with in-memory and Redis implementations, a cached repository that
keeps a cache consistent with its backing repository, distributed locking, and a
single-instance periodic task runner.

[![Go Version](https://img.shields.io/badge/go-1.26%2B-blue.svg)](https://golang.org/dl/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Build](https://github.com/Roshick/go-autumn-synchronization/workflows/Build/badge.svg)](https://github.com/Roshick/go-autumn-synchronization/actions)

## Features

- 🗄️ **Generic Cache** - a small `Cache[Entity]` interface with in-memory and Redis backends, plus a singleflight wrapper with `GetOrSet` for stampede protection
- 🔄 **Cached Repository** - a write-through repository that reconciles cache misses, hash mismatches and out-of-band changes with the underlying repository
- 🔒 **Distributed Locker** - a `Locker` interface with best-effort in-memory and Redis-backed (majority quorum) implementations
- ⏰ **Periodic Single Task** - a task runner that executes a task at a fixed interval across a cluster, coordinated through the same `Coordinator`/`Locker` abstraction
- 🪝 **Hooks** - observe every create/update/delete and every cache action through a `Hooks` interface
- 🧬 **Generics throughout** - no type assertions, no `interface{}` payloads on the happy paths

## Table of Contents

- [Installation](#installation)
- [Usage](#usage)
  - [Cache](#cache)
  - [Cached Repository](#cached-repository)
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

The `cache` package defines a generic key/value cache with entries, bulk reads,
retention-aware writes and removal:

```go
import "github.com/Roshick/go-autumn-synchronization/cache"

// in-memory (single process, ignores retention)
c := cache.NewMemoryCache[MyEntity]()

// or Redis-backed (shared between processes)
c, err := cache.NewRedisCache[MyEntity](redisURL, redisPassword, "my-cache")
```

A `SingleflightCache` wraps any `Cache` and adds a `GetOrSet` method that
deduplicates concurrent misses for the same key with a single loader call
(cache-stampede protection):

```go
c := cache.NewSingleflightCache(cache.NewMemoryCache[MyEntity]())

entity, err := c.GetOrSet(ctx, "key1",
	func(ctx context.Context) (MyEntity, error) {
		return loadFromSomewhere(ctx) // called once, even under concurrent misses
	},
	time.Hour, // retention for the stored value
)
```

All `Cache` methods are delegated, so a `SingleflightCache` can be used
wherever a `Cache` is expected. Deduplication is per-process only — a shared
backend such as Redis cannot deduplicate callers across processes.

### Cached Repository

`CachedRepository` wraps a `Repository` and a `Cache` so that reads are served from
the cache, writes go through to the repository first, and inconsistencies are
reconciled lazily:

```go
import (
	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/Roshick/go-autumn-synchronization/cachedrepository"
	"github.com/Roshick/go-autumn-synchronization/locker"
)

repoCache := cache.NewRedisCache[MyEntity](redisURL, redisPassword, "my-repo-cache")
lock := locker.NewRedisLocker(redisURL, redisPassword)

cr := cachedrepository.NewCachedRepository(
	"my-repo",          // key prefix for cache keys and lock keys
	myRepository,       // Repository[MyEntity, MyChangeContext]
	repoCache,          // cache.Cache[MyEntity]
	cachedrepository.NewNoProcessor[MyEntity](), // or a custom Processor
	lock,               // Locker (nil disables locking)
	myHooks,            // Hooks (nil disables hook calls)
)

entity, hash, err := cr.Read(ctx, "entity-name")
err = cr.Update(ctx, "entity-name", newEntity, hash, &changeContext)
err = cr.ReconcileAll(ctx) // full two-way synchronization, e.g. on startup
```

`Update` takes the hash returned by `Read`; if the entity changed in the
repository since then it fails with `ErrHashMismatch` and reconciles the cache
before returning the error.

### Locker

The `locker` package provides mutual exclusion for the cached repository and the
periodic task runner:

```go
import "github.com/Roshick/go-autumn-synchronization/locker"

// best effort, single process
l := locker.NewMemoryLocker()

// Redis-based, requires a majority of 2 lock holders
l, err := locker.NewRedisLocker(redisURL, redisPassword)

ctx, cancel, err := l.ObtainLock(ctx, "my-key")
defer cancel()
```

Note that `NewMemoryLocker` is non-blocking: a caller that cannot obtain the lock
returns as soon as its context is done, without holding the lock.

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
  `.../pkg/cache` (same for `cachedrepository`, `locker` and `periodictask`).
- **Context**: the deprecated `golang.org/x/net/context` import has been replaced
  with the standard library `context` everywhere. `golang.org/x/net` is no longer
  a direct dependency.

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request, or open an issue to report bugs or request new features.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.