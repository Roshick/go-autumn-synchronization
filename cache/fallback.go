package cache

import (
	"context"
	"sync"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

// FallbackOptions configures a fallbackCache.
type FallbackOptions struct {
	// OperationTimeout bounds every single call to the primary backend.
	// Zero or a negative value disables the timeout wrapper.
	OperationTimeout time.Duration
	// Cooldown is how long the primary backend is skipped after a failure.
	// Zero retries the primary on every call.
	Cooldown time.Duration
}

// DegradedCache is an optional interface implemented by Cache wrappers that
// can report a degraded state, for example after a backend failure. Discover
// it with a type assertion: if degraded, ok := c.(cache.DegradedCache); ok {
// degraded.Degraded() }.
type DegradedCache interface {
	// Degraded reports whether the cache is currently serving operations
	// from a fallback because its primary backend failed.
	Degraded() bool
}

// fallbackCache routes operations to a primary Cache and serves operations
// from an in-process fallback cache whenever the primary is unreachable,
// slow, or failing.
type fallbackCache[Entity any] struct {
	name       string
	newPrimary func() (Cache[Entity], error)
	fallback   Cache[Entity]
	opts       FallbackOptions
	now        func() time.Time

	mu               sync.Mutex
	primary          Cache[Entity]
	connecting       bool
	degraded         bool
	unavailableUntil time.Time
}

// NewFallbackCache returns a cache that routes operations to the primary
// backend created by newPrimary and serves them from fallback if the primary
// is unreachable, times out (OperationTimeout), or fails. A failing primary
// is skipped for Cooldown, after which the next call retries it.
//
// The primary connects lazily and outside the wrapper's lock, so constructing
// the wrapper never blocks or fails when the primary backend is down, and
// concurrent calls never queue behind a connection attempt: they are served
// from the fallback while a connection is being established. Cancellation of
// the caller's context propagates to the caller and is not counted as a
// primary failure.
//
// Because the constructor returns the Cache interface, reach the optional
// [DegradedCache] through a type assertion:
// if degraded, ok := c.(cache.DegradedCache); ok { degraded.Degraded() }.
func NewFallbackCache[Entity any](
	name string,
	newPrimary func() (Cache[Entity], error),
	fallback Cache[Entity],
	opts FallbackOptions,
) Cache[Entity] {
	return &fallbackCache[Entity]{
		name:       name,
		newPrimary: newPrimary,
		fallback:   fallback,
		opts:       opts,
		now:        time.Now,
	}
}

func (c *fallbackCache[Entity]) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (*Entity, error) {
		return target.GetOrSet(callCtx, key, loader, retention)
	})
}

func (c *fallbackCache[Entity]) Entries(
	ctx context.Context,
) (map[string]Entity, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (map[string]Entity, error) {
		return target.Entries(callCtx)
	})
}

func (c *fallbackCache[Entity]) Keys(
	ctx context.Context,
) ([]string, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) ([]string, error) {
		return target.Keys(callCtx)
	})
}

func (c *fallbackCache[Entity]) Values(
	ctx context.Context,
) ([]Entity, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) ([]Entity, error) {
		return target.Values(callCtx)
	})
}

func (c *fallbackCache[Entity]) Set(
	ctx context.Context,
	key string,
	value Entity,
	retention time.Duration,
) error {
	_, err := withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (struct{}, error) {
		return struct{}{}, target.Set(callCtx, key, value, retention)
	})
	return err
}

func (c *fallbackCache[Entity]) Get(
	ctx context.Context,
	key string,
) (*Entity, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (*Entity, error) {
		return target.Get(callCtx, key)
	})
}

func (c *fallbackCache[Entity]) Remove(
	ctx context.Context,
	key string,
) error {
	// entries may live in either cache, so always clear the fallback as well
	if err := c.fallback.Remove(ctx, key); err != nil {
		return err
	}
	_, err := withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (struct{}, error) {
		return struct{}{}, target.Remove(callCtx, key)
	})
	return err
}

func (c *fallbackCache[Entity]) RemainingRetention(
	ctx context.Context,
	key string,
) (time.Duration, error) {
	return withFallback(ctx, c, func(target Cache[Entity], callCtx context.Context) (time.Duration, error) {
		return target.RemainingRetention(callCtx, key)
	})
}

// Degraded reports whether the cache is currently serving operations from
// the fallback because the primary backend failed. It stays true until an
// operation against the primary succeeds again, independently of the
// cooldown window.
func (c *fallbackCache[Entity]) Degraded() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.degraded
}

// acquirePrimary returns the primary cache, or nil if it should currently be
// bypassed because of a cooldown or an in-progress connection attempt. The
// connection is established outside the lock so concurrent requests use the
// fallback instead of waiting for it.
func (c *fallbackCache[Entity]) acquirePrimary(ctx context.Context) Cache[Entity] {
	c.mu.Lock()
	if c.now().Before(c.unavailableUntil) || c.connecting {
		c.mu.Unlock()
		return nil
	}
	if c.primary != nil {
		primary := c.primary
		c.mu.Unlock()
		return primary
	}
	c.connecting = true
	c.mu.Unlock()

	primary, err := c.newPrimary()

	c.mu.Lock()
	c.connecting = false
	if err == nil {
		c.primary = primary
	}
	c.mu.Unlock()

	if err != nil {
		c.markUnavailable(ctx, err)
		return nil
	}
	return primary
}

func (c *fallbackCache[Entity]) markUnavailable(ctx context.Context, reason error) {
	c.mu.Lock()
	c.unavailableUntil = c.now().Add(c.opts.Cooldown)
	wasDegraded := c.degraded
	c.degraded = true
	c.mu.Unlock()

	if !wasDegraded {
		aulogging.Logger.Ctx(ctx).Warn().WithErr(reason).Printf(
			"primary cache '%s' is unavailable, falling back to the fallback cache (retrying every %s)",
			c.name, c.opts.Cooldown)
	} else {
		aulogging.Logger.Ctx(ctx).Debug().WithErr(reason).Printf(
			"primary cache '%s' is still unavailable", c.name)
	}
}

func (c *fallbackCache[Entity]) markAvailable(ctx context.Context) {
	c.mu.Lock()
	wasDegraded := c.degraded
	c.degraded = false
	c.mu.Unlock()

	if wasDegraded {
		aulogging.Logger.Ctx(ctx).Info().Printf("primary cache '%s' is available again", c.name)
	}
}

// withFallback runs op against the primary cache when available and applies
// the fallback rules: a primary error or timeout is served from the fallback
// and degrades the cache, caller cancellation propagates without degrading,
// and a cooldown skips the primary entirely.
func withFallback[Entity, Result any](
	ctx context.Context,
	c *fallbackCache[Entity],
	op func(target Cache[Entity], callCtx context.Context) (Result, error),
) (Result, error) {
	var zero Result
	primary := c.acquirePrimary(ctx)
	if primary == nil {
		return op(c.fallback, ctx)
	}

	callCtx := ctx
	cancel := func() {}
	if c.opts.OperationTimeout > 0 {
		var timeoutCancel context.CancelFunc
		callCtx, timeoutCancel = context.WithTimeout(ctx, c.opts.OperationTimeout)
		cancel = timeoutCancel
	}

	result, err := op(primary, callCtx)
	cancel()
	if err == nil {
		c.markAvailable(ctx)
		return result, nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		// the caller gave up, which says nothing about the health of the primary
		return zero, ctxErr
	}
	c.markUnavailable(ctx, err)
	return op(c.fallback, ctx)
}
