package locker

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/redis/rueidis"
	"github.com/redis/rueidis/rueidislock"
)

const redisLockKeyMajority = 2

type redisLocker struct {
	locker rueidislock.Locker

	// ownsClient is true when this locker created the rueidis client itself
	// and therefore closes it in Close.
	ownsClient bool
	// closed makes Close idempotent.
	closed atomic.Bool
}

func NewRedisLocker(
	redisURL string,
	redisPassword string,
) (Locker, error) {
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{redisURL},
		Password:    redisPassword,
	})
	if err != nil {
		return nil, err
	}

	locker, err := newRedisLocker(client, true)
	if err != nil {
		client.Close()
		return nil, err
	}

	return locker, nil
}

// NewRedisLockerWithClient returns a locker that uses the given rueidis
// client, which lets callers configure options (TLS, database selection,
// Sentinel or Cluster addresses, timeouts) and share one client across
// instances. The caller keeps ownership of the client: Close on the returned
// locker does not close it. Since the constructor returns the Locker
// interface, close it via the optional pattern:
// if closer, ok := l.(interface{ Close() }); ok { closer.Close() }.
func NewRedisLockerWithClient(
	client rueidis.Client,
) (Locker, error) {
	return newRedisLocker(client, false)
}

func newRedisLocker(
	client rueidis.Client,
	ownsClient bool,
) (Locker, error) {
	locker, err := rueidislock.NewLocker(rueidislock.LockerOption{
		ClientBuilder: func(rueidis.ClientOption) (rueidis.Client, error) {
			return client, nil
		},
		KeyMajority: redisLockKeyMajority,
	})
	if err != nil {
		return nil, err
	}

	return &redisLocker{
		locker:     locker,
		ownsClient: ownsClient,
	}, nil
}

func (l *redisLocker) ObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, error) {
	return l.locker.WithContext(ctx, key)
}

// TryObtainLock tries to acquire the lock without waiting. The bool result is
// false when the lock is held by others; this is signalled without an error.
// redisLocker implements the optional locker.TryLocker interface; existing
// Coordinator implementations that only use ObtainLock are unaffected.
func (l *redisLocker) TryObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, bool, error) {
	lockCtx, cancel, err := l.locker.TryWithContext(ctx, key)
	if errors.Is(err, rueidislock.ErrNotLocked) {
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	return lockCtx, cancel, true, nil
}

// Close closes the underlying rueidis client if this locker owns it.
// Lockers built by NewRedisLockerWithClient leave the caller-owned client
// open. Repeated calls are safe.
func (l *redisLocker) Close() {
	if !l.ownsClient {
		return
	}
	if l.closed.CompareAndSwap(false, true) {
		l.locker.Close()
	}
}
