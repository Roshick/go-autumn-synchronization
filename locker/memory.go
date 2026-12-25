package locker

import (
	"context"
	"sync"
)

type memoryLocker struct {
	locks sync.Map
}

type memoryLock struct {
	released chan struct{}
}

func NewMemoryLocker() Locker {
	return &memoryLocker{}
}

// ObtainLock acquires the lock, waiting until it is free or the context is
// done. If the context is canceled while waiting, an error is returned and
// the lock is not acquired.
func (l *memoryLocker) ObtainLock(ctx context.Context, key string) (context.Context, context.CancelFunc, error) {
	for {
		acquired, lockCtx, cancel, err := l.acquireNonBlocking(ctx, key)
		if err != nil {
			return nil, nil, err
		}
		if acquired {
			return lockCtx, cancel, nil
		}

		current, ok := l.locks.Load(key)
		if !ok {
			// The holder released the lock in the meantime; retry.
			continue
		}
		heldLock, ok := current.(*memoryLock)
		if !ok {
			continue
		}
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-heldLock.released:
		}
	}
}

// TryObtainLock tries to acquire the lock without waiting. The bool result is
// false when the lock is held by others; this is signalled without an error.
// memoryLocker implements the optional locker.TryLocker interface; existing
// Coordinator implementations that only use ObtainLock are unaffected.
func (l *memoryLocker) TryObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, bool, error) {
	acquired, lockCtx, cancel, err := l.acquireNonBlocking(ctx, key)
	if err != nil {
		return nil, nil, false, err
	}
	if !acquired {
		return nil, nil, false, nil
	}
	return lockCtx, cancel, true, nil
}

// Close is a no-op for the memory backend. It exists so that code written
// against the optional Close pattern (interface{ Close() }) works uniformly
// across backends.
func (l *memoryLocker) Close() {
}

// acquireNonBlocking attempts a single acquisition without waiting. The bool
// result is false when the key is currently held by another lock.
func (l *memoryLocker) acquireNonBlocking(
	ctx context.Context,
	key string,
) (bool, context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return false, nil, nil, err
	}

	lock := &memoryLock{released: make(chan struct{})}
	current, loaded := l.locks.LoadOrStore(key, lock)
	if loaded {
		_ = current
		return false, nil, nil, nil
	}

	if err := ctx.Err(); err != nil {
		l.locks.Delete(key)
		close(lock.released)
		return false, nil, nil, err
	}

	lockCtx, cancel := context.WithCancel(ctx)
	go func() {
		<-lockCtx.Done()
		l.locks.Delete(key)
		close(lock.released)
	}()
	return true, lockCtx, cancel, nil
}
