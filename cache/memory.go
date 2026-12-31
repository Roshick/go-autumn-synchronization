package cache

import (
	"context"
	"encoding/json"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// memoryCache stores JSON copies of values. Entries written with a positive
// retention expire lazily: expired entries are never returned and are removed
// when they are accessed or by a sweep that runs on writes. No background
// goroutine is started.
//
// The JSON round trip on every Set and Get is deliberate: callers receive
// private copies of the cached values, so mutating a value never affects the
// cache or other callers. Values that must not pay the copy cost can use
// NewNativeCache, which requires the values to be immutable by contract.
type memoryCache[Entity any] struct {
	valueCache[string]
}

func NewMemoryCache[Entity any]() Cache[Entity] {
	return &memoryCache[Entity]{}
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
	c.rangeLive(func(key string, entry *storedEntry[string]) bool {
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
	c.rangeLive(func(key string, _ *storedEntry[string]) bool {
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
	c.rangeLive(func(_ string, entry *storedEntry[string]) bool {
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
	c.put(key, string(jsonBytes), retention)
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
	remaining, ok := c.remainingRetention(key, time.Now())
	if !ok {
		return 0, nil
	}
	return remaining, nil
}

// Close is a no-op for the memory backend. It exists so that code written
// against the optional Close pattern (interface{ Close() }) works uniformly
// across backends.
func (c *memoryCache[Entity]) Close() {
}

func unmarshal[Entity any](jsonString string) (*Entity, error) {
	var value Entity
	if err := json.Unmarshal([]byte(jsonString), &value); err != nil {
		return nil, err
	}
	return &value, nil
}
