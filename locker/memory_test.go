package locker

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMemoryLockerObtainAndRelease(t *testing.T) {
	ctx := context.TODO()
	cut := NewMemoryLocker()

	lCtx, cancel, err := cut.ObtainLock(ctx, "key1")
	require.Nil(t, err)
	require.NotNil(t, lCtx)

	// different keys can be locked in parallel
	lCtx2, cancel2, err := cut.ObtainLock(ctx, "key2")
	require.Nil(t, err)
	require.NotNil(t, lCtx2)
	cancel2()

	cancel()

	// a fresh lock on a different key must work immediately afterwards
	lCtx3, cancel3, err := cut.ObtainLock(ctx, "key3")
	require.Nil(t, err)
	require.NotNil(t, lCtx3)
	cancel3()
}

func TestMemoryLockerCancelledContextReturns(t *testing.T) {
	ctx := context.TODO()
	cut := NewMemoryLocker()

	// a caller with a cancelled context returns immediately, even though
	// no one holds the key yet
	shortCtx, shortCancel := context.WithCancel(ctx)
	shortCancel()
	gotCtx, gotCancel, err := cut.ObtainLock(shortCtx, "key-busy")
	require.Nil(t, err)
	require.NotNil(t, gotCtx)
	gotCancel()

	// now occupy the key so the spin loop is actually exercised
	occupyCtx, occupyCancel, err := cut.ObtainLock(ctx, "key-busy")
	require.Nil(t, err)
	require.NotNil(t, occupyCtx)

	// a second attempt on the busy key with a cancelled context must return
	// promptly instead of blocking forever
	gotCtx2, gotCancel2, err := cut.ObtainLock(shortCtx, "key-busy")
	require.Nil(t, err)
	require.NotNil(t, gotCtx2)
	gotCancel2()

	occupyCancel()
}

func TestMemoryLockerTimeoutContextReturns(t *testing.T) {
	ctx := context.TODO()
	cut := NewMemoryLocker()

	occupyCtx, occupyCancel, err := cut.ObtainLock(ctx, "busy-key")
	require.Nil(t, err)
	require.NotNil(t, occupyCtx)

	// with a deadline context, the spin loop must terminate once the deadline
	// passes instead of deadlocking the test
	shortCtx, shortCancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer shortCancel()
	gotCtx, gotCancel, err := cut.ObtainLock(shortCtx, "busy-key")
	require.Nil(t, err)
	require.NotNil(t, gotCtx)
	gotCancel()

	occupyCancel()
}
