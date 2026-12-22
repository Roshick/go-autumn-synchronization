package locker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Roshick/go-autumn-synchronization/locker"
)

func TestMemoryLockerObtainAndRelease(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := locker.NewMemoryLocker()

	lCtx, cancel, err := cut.ObtainLock(ctx, "key1")
	require.NoError(t, err)
	require.NotNil(t, lCtx)

	// different keys can be locked in parallel
	lCtx2, cancel2, err := cut.ObtainLock(ctx, "key2")
	require.NoError(t, err)
	require.NotNil(t, lCtx2)
	cancel2()

	cancel()

	// a fresh lock on a different key must work immediately afterwards
	lCtx3, cancel3, err := cut.ObtainLock(ctx, "key3")
	require.NoError(t, err)
	require.NotNil(t, lCtx3)
	cancel3()
}

func TestMemoryLockerCanceledContextReturns(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := locker.NewMemoryLocker()

	shortCtx, shortCancel := context.WithCancel(ctx)
	shortCancel()
	gotCtx, gotCancel, err := cut.ObtainLock(shortCtx, "key-busy")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, gotCtx)
	require.Nil(t, gotCancel)

	occupyCtx, occupyCancel, err := cut.ObtainLock(ctx, "key-busy")
	require.NoError(t, err)
	require.NotNil(t, occupyCtx)

	gotCtx2, gotCancel2, err := cut.ObtainLock(shortCtx, "key-busy")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, gotCtx2)
	require.Nil(t, gotCancel2)

	occupyCancel()
}

func TestMemoryLockerTimeoutContextReturns(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := locker.NewMemoryLocker()

	occupyCtx, occupyCancel, err := cut.ObtainLock(ctx, "busy-key")
	require.NoError(t, err)
	require.NotNil(t, occupyCtx)

	// with a deadline context, the spin loop must terminate once the deadline
	// passes instead of deadlocking the test
	shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer shortCancel()
	gotCtx, gotCancel, err := cut.ObtainLock(shortCtx, "busy-key")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, gotCtx)
	require.Nil(t, gotCancel)

	occupyCancel()
}

func TestMemoryLockerWaiterAcquiresAfterRelease(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker()
	ownerCtx, releaseOwner, err := cut.ObtainLock(context.Background(), "shared-key")
	require.NoError(t, err)
	require.NotNil(t, ownerCtx)

	waiterStarted := make(chan struct{})
	type lockResult struct {
		ctx     context.Context
		release context.CancelFunc
		err     error
	}
	waiterResult := make(chan lockResult, 1)
	go func() {
		close(waiterStarted)
		waiterCtx, releaseWaiter, waiterErr := cut.ObtainLock(context.Background(), "shared-key")
		waiterResult <- lockResult{ctx: waiterCtx, release: releaseWaiter, err: waiterErr}
	}()
	<-waiterStarted

	select {
	case result := <-waiterResult:
		t.Fatalf("waiter should not acquire a held lock: %v", result.err)
	case <-time.After(20 * time.Millisecond):
	}

	releaseOwner()
	select {
	case result := <-waiterResult:
		require.NoError(t, result.err)
		require.NotNil(t, result.ctx)
		require.NotNil(t, result.release)
		result.release()
	case <-time.After(time.Second):
		t.Fatal("waiter did not acquire the lock after it was released")
	}
}
