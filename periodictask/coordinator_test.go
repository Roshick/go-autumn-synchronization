//nolint:testpackage // the tests exercise unexported internals of the periodictask package
package periodictask

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/Roshick/go-autumn-synchronization/locker"
)

func TestCoordinatorTimestampRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := cache.NewMemoryCache[time.Time]()
	cut := NewCoordinator(locker.NewMemoryLocker(), store, 0)

	ts, err := cut.LastRunTimestamp(ctx, "task-a")
	require.NoError(t, err)
	require.Nil(t, ts, "a task that never ran has no timestamp")

	before := time.Now()
	require.NoError(t, cut.UpdateLastRunTimestamp(ctx, "task-a"))
	ts, err = cut.LastRunTimestamp(ctx, "task-a")
	require.NoError(t, err)
	require.NotNil(t, ts)
	require.False(t, ts.Before(before.Add(-time.Second)))
	require.False(t, ts.After(time.Now().Add(time.Second)))
}

func TestCoordinatorRetentionExpiresTimestamp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := cache.NewMemoryCache[time.Time]()
	cut := NewCoordinator(locker.NewMemoryLocker(), store, 50*time.Millisecond)

	require.NoError(t, cut.UpdateLastRunTimestamp(ctx, "task-a"))
	ts, err := cut.LastRunTimestamp(ctx, "task-a")
	require.NoError(t, err)
	require.NotNil(t, ts)

	time.Sleep(120 * time.Millisecond)
	ts, err = cut.LastRunTimestamp(ctx, "task-a")
	require.NoError(t, err)
	require.Nil(t, ts, "an expired timestamp makes the task eligible to run again")
}

func TestCoordinatorUsesNamespacedKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := cache.NewMemoryCache[time.Time]()
	cut := NewCoordinator(locker.NewMemoryLocker(), store, 0)

	require.NoError(t, cut.UpdateLastRunTimestamp(ctx, "task-a"))

	keys, err := store.Keys(ctx)
	require.NoError(t, err)
	require.Contains(t, keys, "periodictask|task-a", "timestamps must be stored under a namespaced key")

	// An application-level key with the same name must not collide.
	ts, err := store.Get(ctx, "task-a")
	require.NoError(t, err)
	require.Nil(t, ts)
}

func TestCoordinatorDelegatesLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cut := NewCoordinator(locker.NewMemoryLocker(), cache.NewMemoryCache[time.Time](), 0)

	lockCtx, cancel, err := cut.ObtainLock(ctx, "task-a")
	require.NoError(t, err)
	require.NotNil(t, lockCtx)
	cancel()

	// The memory locker is non-reentrant: the lock is available again once
	// the cancellation has been processed.
	require.Eventually(t, func() bool {
		reacquiredCtx, reacquiredCancel, reacquireErr := cut.ObtainLock(ctx, "task-a")
		require.NoError(t, reacquireErr)
		reacquiredCancel()
		return reacquiredCtx != nil
	}, time.Second, 5*time.Millisecond)
}

func TestCoordinatorForwardsTryLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cut := NewCoordinator(locker.NewMemoryLocker(), cache.NewMemoryCache[time.Time](), 0)

	tryLocker, ok := any(cut).(locker.TryLocker)
	require.True(t, ok, "the built-in coordinator must expose TryObtainLock")

	lockCtx, cancel, acquired, err := tryLocker.TryObtainLock(ctx, "task-a")
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, lockCtx)

	_, _, acquired, err = tryLocker.TryObtainLock(ctx, "task-a")
	require.NoError(t, err, "a held lock is signalled by the bool, not by an error")
	require.False(t, acquired)

	cancel()
	require.Eventually(t, func() bool {
		_, _, reacquired, reacquireErr := tryLocker.TryObtainLock(ctx, "task-a")
		require.NoError(t, reacquireErr)
		return reacquired
	}, time.Second, 5*time.Millisecond, "the lock must be available again after cancellation")
}

// blockingOnlyLocker hides the optional TryLocker capability of an existing
// custom locker, as coordinators written before v1.3.0 do.
type blockingOnlyLocker struct {
	inner locker.Locker
}

func (l blockingOnlyLocker) ObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, error) {
	return l.inner.ObtainLock(ctx, key)
}

func TestCoordinatorTryLockFallsBackToBlockingLocker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cut := NewCoordinator(
		blockingOnlyLocker{inner: locker.NewMemoryLocker()},
		cache.NewMemoryCache[time.Time](),
		0,
	)

	tryLocker, ok := any(cut).(locker.TryLocker)
	require.True(t, ok)

	lockCtx, cancel, acquired, err := tryLocker.TryObtainLock(ctx, "task-a")
	require.NoError(t, err)
	require.True(t, acquired, "without TryLocker support the coordinator blocks and reports success")
	require.NotNil(t, lockCtx)
	cancel()
}
