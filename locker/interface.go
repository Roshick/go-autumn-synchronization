package locker

import (
	"context"
)

type Locker interface {
	ObtainLock(
		ctx context.Context,
		key string,
	) (context.Context, context.CancelFunc, error)
}

// TryLocker is an optional capability that a Locker may implement to support
// non-blocking lock acquisition. The built-in memory and Redis lockers
// implement it, and the built-in periodictask coordinator forwards it. Callers
// and coordinators discover it via a type assertion, so existing Locker
// implementations do not need to add anything:
//
//	if tryLocker, ok := l.(locker.TryLocker); ok {
//		ctx, cancel, acquired, err := tryLocker.TryObtainLock(ctx, key)
//		...
//	}
type TryLocker interface {
	// TryObtainLock tries to acquire the lock without waiting. The bool result
	// is false when the lock is held by others; this is signalled without an
	// error.
	TryObtainLock(
		ctx context.Context,
		key string,
	) (context.Context, context.CancelFunc, bool, error)
}
