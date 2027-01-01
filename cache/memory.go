package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// memoryCache stores copies of values. Entries written with a positive
// retention expire lazily: expired entries are never returned and are removed
// when they are accessed or by a sweep that runs on writes. No background
// goroutine is started.
//
// Values are copied on Set and on every Get so callers receive private
// copies: mutating a value never affects the cache or other callers. Plain
// []byte values take a fast path that stores the raw bytes and copies them
// with [slices.Clone] instead of paying the base64 JSON round trip, which
// dominates the cost for large byte slices. Values that must not pay any copy
// cost can use [NewNativeCache], which requires the values to be immutable by
// contract.
type memoryCache[Entity any] struct {
	// The store holds strings (JSON-encoded values) and raw []byte values
	// (the byte-slice fast path), so the storage type is any.
	valueCache[any]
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
	c.rangeLive(func(key string, entry *storedEntry[any]) bool {
		vPtr, err := decode[Entity](entry.value)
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
	c.rangeLive(func(key string, _ *storedEntry[any]) bool {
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
	c.rangeLive(func(_ string, entry *storedEntry[any]) bool {
		vPtr, err := decode[Entity](entry.value)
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
	if bytes, ok := asBytes(value); ok {
		// Byte-slice fast path: store a raw copy instead of the base64 JSON
		// encoding. The clone keeps the cached bytes independent of the
		// caller's slice, matching the copy semantics of the JSON path.
		c.put(key, slices.Clone(bytes), retention)
		return nil
	}
	jsonBytes, err := json.Marshal(value)
	if err != nil {
		return err
	}
	// jsonBytes is freshly allocated, so storing the string form directly
	// cannot alias any caller-owned memory.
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
	return decode[Entity](entry.value)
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

// asBytes reports whether value is a plain []byte, which the memory cache
// stores raw instead of base64-encoding it into JSON. Named byte-slice types
// (e.g. type Chart []byte) do not match and fall back to the JSON path.
func asBytes[Entity any](value Entity) ([]byte, bool) {
	bytes, ok := any(value).([]byte)
	return bytes, ok
}

// decode turns a stored value back into a fresh Entity. Raw byte slices are
// cloned so every caller gets private bytes; JSON strings are unmarshaled,
// which copies by construction.
func decode[Entity any](stored any) (*Entity, error) {
	var value Entity
	switch storedValue := stored.(type) {
	case []byte:
		target, ok := any(&value).(*[]byte)
		if !ok {
			return nil, fmt.Errorf(
				"cached value is a byte slice but the cache entity is %T", value)
		}
		*target = slices.Clone(storedValue)
		return &value, nil
	case string:
		return unmarshal[Entity](storedValue)
	default:
		return nil, fmt.Errorf("unexpected stored cache value of type %T", stored)
	}
}
