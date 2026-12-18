package cache

import (
	"context"
	"time"
)

type Cache[Entity any] interface {
	// GetOrSet returns a cached value or loads and stores it on a miss. The
	// context of the caller that starts the shared load is passed to the loader;
	// other callers may stop waiting when their own contexts are canceled. If
	// the load owner's context is canceled, the shared load is canceled for all
	// callers waiting on it. Loader panics are recovered and returned as errors.
	GetOrSet(
		ctx context.Context,
		key string,
		loader func(context.Context) (Entity, error),
		retention time.Duration,
	) (*Entity, error)

	Entries(
		ctx context.Context,
	) (map[string]Entity, error)

	Keys(
		ctx context.Context,
	) ([]string, error)

	Values(
		ctx context.Context,
	) ([]Entity, error)

	Set(
		ctx context.Context,
		key string,
		value Entity,
		retention time.Duration,
	) error

	Get(
		ctx context.Context,
		key string,
	) (*Entity, error)

	Remove(
		ctx context.Context,
		key string,
	) error

	RemainingRetention(
		ctx context.Context,
		key string,
	) (time.Duration, error)
}
