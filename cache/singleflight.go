package cache

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// getOrSet returns a cached value or loads and stores it on a miss. It checks
// the cache again after joining the singleflight so a caller that missed
// before another load completed does not start a duplicate load.
func getOrSet[Entity any](
	ctx context.Context,
	cache Cache[Entity],
	group *singleflight.Group,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	if cached, err := cache.Get(ctx, key); err != nil {
		return nil, err
	} else if cached != nil {
		return cached, nil
	}

	//nolint:nonamedreturns // deferred panic recovery rewrites the returned value and error
	resultCh := group.DoChan(key, func() (value any, err error) {
		defer func() {
			if recovered := recover(); recovered != nil {
				value = nil
				err = fmt.Errorf("cache GetOrSet load panicked: %v", recovered)
			}
		}()

		if cached, cacheErr := cache.Get(ctx, key); cacheErr != nil {
			return nil, cacheErr
		} else if cached != nil {
			return getOrSetResult[Entity]{value: *cached}, nil
		}

		loaded, err := loader(ctx)
		if err != nil {
			return nil, err
		}
		if setErr := cache.Set(ctx, key, loaded, retention); setErr != nil {
			aulogging.Logger.Ctx(ctx).Warn().WithErr(setErr).Printf("failed to store value of '%s' in cache", key)
		}
		return getOrSetResult[Entity]{value: loaded}, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-resultCh:
		if result.Err != nil {
			return nil, result.Err
		}
		loaded, ok := result.Val.(getOrSetResult[Entity])
		if !ok {
			return nil, fmt.Errorf("unexpected cache loader result type %T", result.Val)
		}
		return &loaded.value, nil
	}
}

type getOrSetResult[Entity any] struct {
	value Entity
}
