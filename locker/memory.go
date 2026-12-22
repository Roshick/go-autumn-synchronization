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

func (l *memoryLocker) ObtainLock(ctx context.Context, key string) (context.Context, context.CancelFunc, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	for {
		lock := &memoryLock{released: make(chan struct{})}
		current, loaded := l.locks.LoadOrStore(key, lock)
		if !loaded {
			if err := ctx.Err(); err != nil {
				l.locks.Delete(key)
				close(lock.released)
				return nil, nil, err
			}

			lockCtx, cancel := context.WithCancel(ctx)
			go func() {
				<-lockCtx.Done()
				l.locks.Delete(key)
				close(lock.released)
			}()
			return lockCtx, cancel, nil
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
