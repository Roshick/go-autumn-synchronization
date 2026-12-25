package locker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Roshick/go-autumn-synchronization/locker"
)

func TestMemoryLockerTryObtainLockImplementsOptionalInterface(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker()
	_, ok := any(cut).(locker.TryLocker)
	require.True(t, ok, "memory locker must implement the optional TryLocker interface")
}

func TestMemoryLockerTryObtainLockAcquiresWhenFree(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker().(locker.TryLocker)
	ctx := context.Background()

	lockCtx, cancel, acquired, err := cut.TryObtainLock(ctx, "k")
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, lockCtx)
	cancel()
}

func TestMemoryLockerTryObtainLockDoesNotWaitWhenHeld(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker().(locker.TryLocker)
	ctx := context.Background()

	heldCtx, release, acquired, err := cut.TryObtainLock(ctx, "k")
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, heldCtx)

	start := time.Now()
	_, _, acquired, err = cut.TryObtainLock(ctx, "k")
	require.NoError(t, err, "a held lock is signalled by the bool, not by an error")
	require.False(t, acquired)
	require.Less(t, time.Since(start), 100*time.Millisecond, "TryObtainLock must not block while the lock is held")

	release()

	// The release is processed asynchronously by the holder's cleanup
	// goroutine, so reacquisition may need a moment.
	require.Eventually(t, func() bool {
		_, _, reacquired, tryErr := cut.TryObtainLock(ctx, "k")
		require.NoError(t, tryErr)
		return reacquired
	}, time.Second, 5*time.Millisecond, "the lock must be acquirable again after release")
}

func TestMemoryLockerTryObtainLockRespectsContext(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker().(locker.TryLocker)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, acquired, err := cut.TryObtainLock(ctx, "k")
	require.Error(t, err)
	require.False(t, acquired)
}

func TestMemoryLockerCloseIsNoOp(t *testing.T) {
	t.Parallel()
	cut := locker.NewMemoryLocker()
	closer, ok := any(cut).(interface{ Close() })
	require.True(t, ok)
	closer.Close()
	closer.Close()

	// The locker keeps working after Close.
	ctx, cancel, err := cut.ObtainLock(context.Background(), "k")
	require.NoError(t, err)
	require.NotNil(t, ctx)
	cancel()
}
