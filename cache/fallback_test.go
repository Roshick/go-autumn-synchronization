//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// fakeCache delegates storage to a memory cache but lets tests switch it
// into failing or hanging mode and count the calls it receives.
type fakeCache[Entity any] struct {
	Cache[Entity]

	mu      sync.Mutex
	calls   int
	hanging bool
	failing bool

	delegate *memoryCache[Entity]
}

func newFakeCache[Entity any]() *fakeCache[Entity] {
	return &fakeCache[Entity]{delegate: &memoryCache[Entity]{}}
}

func (f *fakeCache[Entity]) check(ctx context.Context) error {
	f.mu.Lock()
	f.calls++
	hanging := f.hanging
	failing := f.failing
	f.mu.Unlock()
	if hanging {
		<-ctx.Done()
		return ctx.Err()
	}
	if failing {
		return errors.New("primary is down")
	}
	return nil
}

func (f *fakeCache[Entity]) Get(ctx context.Context, key string) (*Entity, error) {
	if err := f.check(ctx); err != nil {
		return nil, err
	}
	return f.delegate.Get(ctx, key)
}

func (f *fakeCache[Entity]) Set(ctx context.Context, key string, value Entity, retention time.Duration) error {
	if err := f.check(ctx); err != nil {
		return err
	}
	return f.delegate.Set(ctx, key, value, retention)
}

func (f *fakeCache[Entity]) Remove(ctx context.Context, key string) error {
	return f.delegate.Remove(ctx, key)
}

func (f *fakeCache[Entity]) Calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// testClock makes cooldown behavior deterministic without sleeping.
type testClock struct{ t time.Time }

func (c *testClock) now() time.Time          { return c.t }
func (c *testClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestFallback(
	t *testing.T,
	newPrimary func() (Cache[demoEntity], error),
) (*fallbackCache[demoEntity], Cache[demoEntity], *testClock) {
	t.Helper()
	clock := &testClock{t: time.Unix(1_700_000_000, 0)}
	fallback := NewMemoryCache[demoEntity]()
	wrapper, ok := NewFallbackCache("fallback-test", newPrimary, fallback, FallbackOptions{
		OperationTimeout: 50 * time.Millisecond,
		Cooldown:         30 * time.Second,
	}).(*fallbackCache[demoEntity])
	require.True(t, ok)
	wrapper.now = clock.now
	return wrapper, fallback, clock
}

func TestFallbackCacheUsesPrimaryWhenHealthy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	primary := newFakeCache[demoEntity]()
	wrapper, fallback, _ := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })

	require.NoError(t, wrapper.Set(ctx, "k", demoEntity{Value1: "primary"}, time.Minute))
	value, err := wrapper.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "primary", value.Value1)
	require.Equal(t, 2, primary.Calls())

	inFallback, err := fallback.Get(ctx, "k")
	require.NoError(t, err)
	require.Nil(t, inFallback, "a healthy primary must keep the fallback empty")
	require.False(t, wrapper.Degraded())
}

func TestFallbackCacheStartsWhenPrimaryCannotConnect(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var attempts int
	primary := newFakeCache[demoEntity]()
	wrapper, _, clock := newTestFallback(t, func() (Cache[demoEntity], error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("EOF")
		}
		return primary, nil
	})

	require.NoError(t, wrapper.Set(ctx, "k", demoEntity{Value1: "fallback"}, time.Minute))
	value, err := wrapper.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "fallback", value.Value1)
	require.True(t, wrapper.Degraded())
	require.Equal(t, 1, attempts, "must not reconnect during the cooldown")

	clock.advance(31 * time.Second)
	require.NoError(t, wrapper.Set(ctx, "k2", demoEntity{Value1: "primary"}, time.Minute))
	require.Equal(t, 2, attempts, "must retry the primary after the cooldown")
	require.False(t, wrapper.Degraded())
	inPrimary, err := primary.Get(ctx, "k2")
	require.NoError(t, err)
	require.NotNil(t, inPrimary)
}

func TestFallbackCacheFallsBackOnPrimaryErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	primary := newFakeCache[demoEntity]()
	primary.failing = true
	wrapper, fallback, clock := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })

	require.NoError(t, wrapper.Set(ctx, "k", demoEntity{Value1: "fallback"}, time.Minute))
	inFallback, err := fallback.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, inFallback)

	value, err := wrapper.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, 1, primary.Calls(), "the primary must be bypassed during the cooldown")

	primary.failing = false
	clock.advance(31 * time.Second)
	require.NoError(t, wrapper.Set(ctx, "k3", demoEntity{Value1: "primary"}, time.Minute))
	inPrimary, err := primary.Get(ctx, "k3")
	require.NoError(t, err)
	require.NotNil(t, inPrimary, "the primary must be used again after the cooldown")
	require.False(t, wrapper.Degraded())
}

func TestFallbackCacheTimesOutHangingPrimary(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	primary := newFakeCache[demoEntity]()
	primary.hanging = true
	wrapper, _, _ := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })

	start := time.Now()
	value, err := wrapper.Get(ctx, "k")
	require.NoError(t, err)
	require.Nil(t, value)
	require.Less(t, time.Since(start), time.Second, "the call must not wait beyond the operation timeout")
	require.True(t, wrapper.Degraded())
}

func TestFallbackCachePropagatesCallerCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	primary := newFakeCache[demoEntity]()
	primary.hanging = true
	wrapper, _, _ := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })
	wrapper.opts.OperationTimeout = time.Minute

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()
	_, err := wrapper.Get(ctx, "k")
	require.ErrorIs(t, err, context.Canceled, "caller cancellation must propagate")
	require.False(t, wrapper.Degraded(), "caller cancellation must not mark the primary unavailable")
}

func TestFallbackCacheRemoveClearsFallback(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	primary := newFakeCache[demoEntity]()
	primary.failing = true
	wrapper, fallback, clock := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })

	// While the primary is down the entry only exists in the fallback.
	require.NoError(t, wrapper.Set(ctx, "k", demoEntity{Value1: "fallback"}, time.Minute))
	inFallback, err := fallback.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, inFallback)

	primary.failing = false
	clock.advance(31 * time.Second)

	// Removing must clear the fallback as well, even though the entry never
	// reached the primary.
	require.NoError(t, wrapper.Remove(ctx, "k"))
	inFallback, err = fallback.Get(ctx, "k")
	require.NoError(t, err)
	require.Nil(t, inFallback)
}

func TestFallbackCacheDelegatesGetOrSetToHealthyPrimary(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	primary := NewMemoryCache[demoEntity]()
	wrapper, _, _ := newTestFallback(t, func() (Cache[demoEntity], error) { return primary, nil })

	var loaderCalls int
	value, err := wrapper.GetOrSet(ctx, "k", func(context.Context) (demoEntity, error) {
		loaderCalls++
		return demoEntity{Value1: "loaded"}, nil
	}, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "loaded", value.Value1)
	require.Equal(t, 1, loaderCalls)

	cached, err := wrapper.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, "loaded", cached.Value1)
	require.Equal(t, 1, loaderCalls, "the second call must be served by the primary without reloading")
	require.False(t, wrapper.Degraded())
}

func TestFallbackCacheDelegatesToFallbackWhileDegraded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	wrapper, _, _ := newTestFallback(t, func() (Cache[demoEntity], error) {
		return nil, errors.New("primary is down")
	})

	value, err := wrapper.GetOrSet(ctx, "k", func(context.Context) (demoEntity, error) {
		return demoEntity{Value1: "from-loader"}, nil
	}, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "from-loader", value.Value1)
	require.True(t, wrapper.Degraded())

	entries, err := wrapper.Entries(ctx)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "from-loader", entries["k"].Value1)

	keys, err := wrapper.Keys(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"k"}, keys)

	values, err := wrapper.Values(ctx)
	require.NoError(t, err)
	require.Len(t, values, 1)
	require.Equal(t, "from-loader", values[0].Value1)

	remaining, err := wrapper.RemainingRetention(ctx, "k")
	require.NoError(t, err)
	require.Positive(t, remaining)
}
