//nolint:testpackage // the tests exercise unexported internals of the locker package
package locker

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/rueidis"
	"github.com/redis/rueidis/rueidislock"
	"github.com/stretchr/testify/require"
)

// fakeRedisClient records Close calls. Only the methods used by the locker
// lifecycle code are overridden; the embedded interface stays nil.
type fakeRedisClient struct {
	rueidis.Client

	closeCount int
}

func (f *fakeRedisClient) Close() {
	f.closeCount++
}

// fakeRueidisLocker records Close calls and can stub TryWithContext.
type fakeRueidisLocker struct {
	rueidislock.Locker

	closeCount int
	tryErr     error
	tryCtx     context.Context
	tryCancel  context.CancelFunc
}

func (f *fakeRueidisLocker) Close() {
	f.closeCount++
}

func (f *fakeRueidisLocker) TryWithContext(
	_ context.Context,
	_ string,
) (context.Context, context.CancelFunc, error) {
	if f.tryErr != nil {
		return nil, nil, f.tryErr
	}
	return f.tryCtx, f.tryCancel, nil
}

func TestNewRedisLockerWithClientKeepsCallerClientOpen(t *testing.T) {
	t.Parallel()
	fake := &fakeRedisClient{}

	cut, err := NewRedisLockerWithClient(fake)
	require.NoError(t, err)
	require.NotNil(t, cut)

	// The concrete backend implements the optional TryLocker interface and
	// satisfies the optional Close() pattern.
	_, ok := any(cut).(TryLocker)
	require.True(t, ok)
	closer, ok := any(cut).(interface{ Close() })
	require.True(t, ok)
	closer.Close()
	closer.Close() // repeated Close must be safe
	require.Zero(t, fake.closeCount, "a caller-owned client must not be closed")
}

func TestRedisLockerCloseClosesOwnedClientExactlyOnce(t *testing.T) {
	t.Parallel()
	fake := &fakeRueidisLocker{}
	cut := &redisLocker{
		locker:     fake,
		ownsClient: true,
	}

	cut.Close()
	cut.Close()
	require.Equal(t, 1, fake.closeCount, "an owned client is closed exactly once")
}

func TestRedisLockerCloseLeavesInjectedClientOpen(t *testing.T) {
	t.Parallel()
	fake := &fakeRueidisLocker{}
	cut := &redisLocker{
		locker:     fake,
		ownsClient: false,
	}

	cut.Close()
	require.Zero(t, fake.closeCount, "a caller-owned client must not be closed")
}

func TestRedisLockerTryObtainLockSignalsHeldWithoutError(t *testing.T) {
	t.Parallel()
	fake := &fakeRueidisLocker{tryErr: rueidislock.ErrNotLocked}
	cut := &redisLocker{locker: fake}

	ctx, cancel, acquired, err := cut.TryObtainLock(context.Background(), "k")
	require.NoError(t, err, "a held lock is signalled by the bool, not by an error")
	require.False(t, acquired)
	require.Nil(t, ctx)
	require.Nil(t, cancel)
}

func TestRedisLockerTryObtainLockForwardsAcquisition(t *testing.T) {
	t.Parallel()
	expectedCtx, expectedCancel := context.WithCancel(context.Background())
	t.Cleanup(expectedCancel)
	fake := &fakeRueidisLocker{tryCtx: expectedCtx, tryCancel: expectedCancel}
	cut := &redisLocker{locker: fake}

	ctx, cancel, acquired, err := cut.TryObtainLock(context.Background(), "k")
	require.NoError(t, err)
	require.True(t, acquired)
	require.Same(t, expectedCtx, ctx)
	require.NotNil(t, cancel)
}

func TestRedisLockerTryObtainLockPropagatesOtherErrors(t *testing.T) {
	t.Parallel()
	otherErr := errors.New("boom")
	fake := &fakeRueidisLocker{tryErr: otherErr}
	cut := &redisLocker{locker: fake}

	ctx, cancel, acquired, err := cut.TryObtainLock(context.Background(), "k")
	require.ErrorIs(t, err, otherErr)
	require.False(t, acquired)
	require.Nil(t, ctx)
	require.Nil(t, cancel)
}
