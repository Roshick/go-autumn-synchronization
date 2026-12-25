package cache

import (
	"context"
	"encoding/json"
	"math"
	"sync"
	"sync/atomic"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
	"golang.org/x/sync/singleflight"
)

// minSweepWrites is the minimum number of writes between two sweeps that
// remove expired entries which are never looked up again.
const minSweepWrites = 64

// memoryCache stores JSON copies of values. Entries written with a positive
// retention expire lazily: expired entries are never returned and are removed
// when they are accessed or by a sweep that runs on writes. No background
// goroutine is started.
type memoryCache[Entity any] struct {
	store sync.Map
	group singleflight.Group

	// hasExpiring enables sweeps once any entry was written with retention.
	hasExpiring atomic.Bool
	// writesSinceSweep and sweepThreshold amortize sweeps: a sweep runs once
	// the number of writes reaches the number of entries left by the last one.
	writesSinceSweep atomic.Int64
	sweepThreshold   atomic.Int64
	sweeping         atomic.Bool
}

type memoryEntry struct {
	value string
	// expiresAt is zero for entries without retention.
	expiresAt time.Time
}

func (e *memoryEntry) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

func NewMemoryCache[Entity any]() Cache[Entity] {
	return &memoryCache[Entity]{store: sync.Map{}}
}

func (c *memoryCache[Entity]) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	return getOrSet(ctx, c, &c.group, key, loader, retention)
}

func (c *memoryCache[Entity]) Entries(
	ctx context.Context,
) (map[string]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all entries from cache")
	entries := make(map[string]Entity)
	var firstError error
	c.rangeLive(func(key string, entry *memoryEntry) bool {
		vPtr, err := unmarshal[Entity](entry.value)
		if err != nil {
			firstError = err
			return false
		}
		entries[key] = *vPtr
		return true
	})
	return entries, firstError
}

func (c *memoryCache[Entity]) Keys(
	ctx context.Context,
) ([]string, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all keys from cache")
	keys := make([]string, 0)
	c.rangeLive(func(key string, _ *memoryEntry) bool {
		keys = append(keys, key)
		return true
	})
	return keys, nil
}

func (c *memoryCache[Entity]) Values(
	ctx context.Context,
) ([]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all values from cache")
	values := make([]Entity, 0)
	var firstError error
	c.rangeLive(func(_ string, entry *memoryEntry) bool {
		vPtr, err := unmarshal[Entity](entry.value)
		if err != nil {
			firstError = err
			return false
		}
		values = append(values, *vPtr)
		return true
	})
	return values, firstError
}

func (c *memoryCache[Entity]) Set(
	ctx context.Context,
	key string,
	value Entity,
	retention time.Duration,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("setting value of '%s' in cache", key)
	jsonBytes, err := json.Marshal(value)
	if err != nil {
		return err
	}
	entry := &memoryEntry{value: string(jsonBytes)}
	if retention > 0 {
		entry.expiresAt = time.Now().Add(retention)
		c.hasExpiring.Store(true)
	}
	c.store.Store(key, entry)
	c.maybeSweep()
	return nil
}

func (c *memoryCache[Entity]) Get(
	ctx context.Context,
	key string,
) (*Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching value of '%s' from cache", key)
	entry, ok := c.load(key, time.Now())
	if !ok {
		//nolint:nilnil // a cache miss is signalled by a nil value without an error
		return nil, nil
	}
	return unmarshal[Entity](entry.value)
}

func (c *memoryCache[Entity]) Remove(
	ctx context.Context,
	key string,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("removing value of '%s' from cache", key)
	c.store.Delete(key)
	return nil
}

func (c *memoryCache[Entity]) RemainingRetention(
	_ context.Context,
	key string,
) (time.Duration, error) {
	now := time.Now()
	entry, ok := c.load(key, now)
	if !ok {
		return 0, nil
	}
	if entry.expiresAt.IsZero() {
		return math.MaxInt64, nil
	}
	return entry.expiresAt.Sub(now), nil
}

// Close is a no-op for the memory backend. It exists so that code written
// against the optional Close pattern (interface{ Close() }) works uniformly
// across backends.
func (c *memoryCache[Entity]) Close() {
}

// load returns the live entry for key and removes it if it has expired.
func (c *memoryCache[Entity]) load(key string, now time.Time) (*memoryEntry, bool) {
	value, ok := c.store.Load(key)
	if !ok {
		return nil, false
	}
	entry, ok := value.(*memoryEntry)
	if !ok {
		return nil, false
	}
	if entry.expired(now) {
		// Only delete this exact entry; a concurrent Set may have replaced it.
		c.store.CompareAndDelete(key, entry)
		return nil, false
	}
	return entry, true
}

// rangeLive calls fn for every live entry and removes expired entries.
func (c *memoryCache[Entity]) rangeLive(fn func(key string, entry *memoryEntry) bool) {
	now := time.Now()
	c.store.Range(func(key, value any) bool {
		entry, ok := value.(*memoryEntry)
		if !ok {
			return true
		}
		if entry.expired(now) {
			c.store.CompareAndDelete(key, entry)
			return true
		}
		name, ok := key.(string)
		if !ok {
			return true
		}
		return fn(name, entry)
	})
}

// maybeSweep removes expired entries that are not looked up again. Sweeps run
// on the writing goroutine and their cost is amortized over the writes since
// the previous sweep, so expired entries can at most double the live entries
// (plus minSweepWrites) between sweeps.
func (c *memoryCache[Entity]) maybeSweep() {
	if !c.hasExpiring.Load() {
		return
	}
	writes := c.writesSinceSweep.Add(1)
	if writes < max(minSweepWrites, c.sweepThreshold.Load()) {
		return
	}
	if !c.sweeping.CompareAndSwap(false, true) {
		return
	}
	defer c.sweeping.Store(false)

	c.writesSinceSweep.Store(0)
	var remaining int64
	c.rangeLive(func(string, *memoryEntry) bool {
		remaining++
		return true
	})
	c.sweepThreshold.Store(remaining)
}

func unmarshal[Entity any](jsonString string) (*Entity, error) {
	var value Entity
	if err := json.Unmarshal([]byte(jsonString), &value); err != nil {
		return nil, err
	}
	return &value, nil
}
