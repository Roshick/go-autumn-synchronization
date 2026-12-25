package periodictask

import (
	"context"
	"time"

	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/Roshick/go-autumn-synchronization/locker"
)

// timestampKeyPrefix namespaces periodic-task timestamps inside the supplied
// cache so that task keys cannot collide with unrelated users of the same
// cache instance.
const timestampKeyPrefix = "periodictask|"

// builtInCoordinator is the Coordinator implementation composed of a Locker
// and a timestamp cache. It was not part of the library before v1.3.0;
// applications that bring their own Coordinator are unaffected.
type builtInCoordinator struct {
	locker     locker.Locker
	timestamps cache.Cache[time.Time]
	retention  time.Duration
}

// NewCoordinator returns a Coordinator backed by the given locker and
// timestamp cache, for example a Redis locker with a Redis or memory cache.
//
// LastRunTimestamp reads the timestamp for the task key from the cache and
// UpdateLastRunTimestamp stores the current time with the given retention.
// A positive retention means an old timestamp eventually expires and the
// task becomes eligible to run again; zero or negative retention follows the
// cache contract and does not expire.
//
// If the given locker implements the optional locker.TryLocker interface,
// the coordinator forwards non-blocking acquisition through its own
// TryObtainLock; otherwise TryObtainLock blocks like ObtainLock.
func NewCoordinator(
	l locker.Locker,
	timestamps cache.Cache[time.Time],
	retention time.Duration,
) Coordinator {
	return &builtInCoordinator{
		locker:     l,
		timestamps: timestamps,
		retention:  retention,
	}
}

func (c *builtInCoordinator) ObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, error) {
	return c.locker.ObtainLock(ctx, key)
}

// TryObtainLock forwards to the underlying locker when it implements the
// optional locker.TryLocker interface; otherwise it falls back to blocking
// acquisition and reports success.
func (c *builtInCoordinator) TryObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, bool, error) {
	if tryLocker, ok := c.locker.(locker.TryLocker); ok {
		return tryLocker.TryObtainLock(ctx, key)
	}
	lCtx, cancel, err := c.locker.ObtainLock(ctx, key)
	if err != nil {
		return nil, nil, false, err
	}
	return lCtx, cancel, true, nil
}

func (c *builtInCoordinator) LastRunTimestamp(
	ctx context.Context,
	key string,
) (*time.Time, error) {
	return c.timestamps.Get(ctx, timestampKeyPrefix+key)
}

func (c *builtInCoordinator) UpdateLastRunTimestamp(
	ctx context.Context,
	key string,
) error {
	return c.timestamps.Set(ctx, timestampKeyPrefix+key, time.Now(), c.retention)
}
