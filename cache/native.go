package cache

import (
	"context"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// nativeCache stores values as they are, without the JSON round trip of
// NewMemoryCache. Entries written with a positive retention expire lazily:
// expired entries are never returned and are removed when they are accessed or
// by a sweep that runs on writes. No background goroutine is started.
//
// CONTRACT: callers must treat cached values as immutable. The cache hands out
// the stored value itself (a shallow copy of the value, so mutating scalar
// fields of a returned struct never affects the cache, but reference fields
// such as maps, slices and pointers are shared with the cache and with every
// other caller). Use this cache only for values that are immutable by
// convention, e.g. byte slices that are never written to after caching, or
// lookup structures that are built once and only read afterwards. When in
// doubt, use NewMemoryCache, whose copy-per-access makes mutation harmless.
type nativeCache[Entity any] struct {
	valueCache[Entity]
}

// NewNativeCache returns an in-process cache that stores values without
// copying them. See nativeCache for the immutability contract callers must
// uphold.
func NewNativeCache[Entity any]() Cache[Entity] {
	return &nativeCache[Entity]{}
}

func (c *nativeCache[Entity]) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	return getOrSet(ctx, c, &c.group, key, loader, retention)
}

func (c *nativeCache[Entity]) Entries(
	ctx context.Context,
) (map[string]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all entries from cache")
	entries := make(map[string]Entity)
	c.rangeLive(func(key string, entry *storedEntry[Entity]) bool {
		entries[key] = entry.value
		return true
	})
	return entries, nil
}

func (c *nativeCache[Entity]) Keys(
	ctx context.Context,
) ([]string, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all keys from cache")
	keys := make([]string, 0)
	c.rangeLive(func(key string, _ *storedEntry[Entity]) bool {
		keys = append(keys, key)
		return true
	})
	return keys, nil
}

func (c *nativeCache[Entity]) Values(
	ctx context.Context,
) ([]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all values from cache")
	values := make([]Entity, 0)
	c.rangeLive(func(_ string, entry *storedEntry[Entity]) bool {
		values = append(values, entry.value)
		return true
	})
	return values, nil
}

func (c *nativeCache[Entity]) Set(
	ctx context.Context,
	key string,
	value Entity,
	retention time.Duration,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("setting value of '%s' in cache", key)
	c.put(key, value, retention)
	return nil
}

func (c *nativeCache[Entity]) Get(
	ctx context.Context,
	key string,
) (*Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching value of '%s' from cache", key)
	entry, ok := c.load(key, time.Now())
	if !ok {
		//nolint:nilnil // a cache miss is signalled by a nil value without an error
		return nil, nil
	}
	// Hand out a copy of the value: mutating scalar fields of the copy never
	// reaches the cache. Reference fields stay shared, which is the documented
	// immutability contract of this cache.
	value := entry.value
	return &value, nil
}

func (c *nativeCache[Entity]) Remove(
	ctx context.Context,
	key string,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("removing value of '%s' from cache", key)
	c.store.Delete(key)
	return nil
}

func (c *nativeCache[Entity]) RemainingRetention(
	_ context.Context,
	key string,
) (time.Duration, error) {
	remaining, ok := c.remainingRetention(key, time.Now())
	if !ok {
		return 0, nil
	}
	return remaining, nil
}

// Close is a no-op for the native backend. It exists so that code written
// against the optional Close pattern (interface{ Close() }) works uniformly
// across backends.
func (c *nativeCache[Entity]) Close() {
}
