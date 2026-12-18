package cache

import (
	"context"
	"time"

	"golang.org/x/sync/singleflight"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// SingleflightCache wraps another Cache and adds a GetOrSet method that
// deduplicates concurrent misses for the same key: all callers wait for a
// single loader invocation instead of stampeding the source behind the
// cache. All Cache methods are delegated to the wrapped cache, so a
// SingleflightCache can be used wherever a Cache is expected.
//
// Note that deduplication only happens within a single process. A shared
// backend such as Redis cannot deduplicate callers across processes, so
// with multiple replicas several loads for the same key can still occur.
type SingleflightCache[Entity any] struct {
	cache Cache[Entity]
	group singleflight.Group
}

func NewSingleflightCache[Entity any](
	inner Cache[Entity],
) *SingleflightCache[Entity] {
	return &SingleflightCache[Entity]{cache: inner}
}

// GetOrSet returns the cached value for the key if present. On a miss it
// invokes the loader, stores the result with the given retention and
// returns it. Concurrent calls for the same key share one in-flight load.
// Loader errors are propagated to all waiters and are not cached.
func (c *SingleflightCache[Entity]) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	if cached, err := c.cache.Get(ctx, key); err != nil {
		return nil, err
	} else if cached != nil {
		return cached, nil
	}

	value, err, _ := c.group.Do(key, func() (any, error) {
		loaded, err := loader(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.cache.Set(ctx, key, loaded, retention); err != nil {
			aulogging.Logger.Ctx(ctx).Warn().WithErr(err).Printf("failed to store value of '%s' in cache", key)
		}
		return loaded, nil
	})
	if err != nil {
		return nil, err
	}

	loaded := value.(Entity)
	return &loaded, nil
}

func (c *SingleflightCache[Entity]) Entries(
	ctx context.Context,
) (map[string]Entity, error) {
	return c.cache.Entries(ctx)
}

func (c *SingleflightCache[Entity]) Keys(
	ctx context.Context,
) ([]string, error) {
	return c.cache.Keys(ctx)
}

func (c *SingleflightCache[Entity]) Values(
	ctx context.Context,
) ([]Entity, error) {
	return c.cache.Values(ctx)
}

func (c *SingleflightCache[Entity]) Set(
	ctx context.Context,
	key string,
	value Entity,
	retention time.Duration,
) error {
	return c.cache.Set(ctx, key, value, retention)
}

func (c *SingleflightCache[Entity]) Get(
	ctx context.Context,
	key string,
) (*Entity, error) {
	return c.cache.Get(ctx, key)
}

func (c *SingleflightCache[Entity]) Remove(
	ctx context.Context,
	key string,
) error {
	return c.cache.Remove(ctx, key)
}

func (c *SingleflightCache[Entity]) RemainingRetention(
	ctx context.Context,
	key string,
) (time.Duration, error) {
	return c.cache.RemainingRetention(ctx, key)
}
