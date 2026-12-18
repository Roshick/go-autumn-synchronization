package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/singleflight"
)

func TestMemoryCacheGetOrSetDeduplicates(t *testing.T) {
	ctx := context.TODO()
	var calls atomic.Int64
	var loadBarrier sync.WaitGroup
	loadBarrier.Add(1)
	cut := NewMemoryCache[demoEntity]()

	loader := func(context.Context) (demoEntity, error) {
		calls.Add(1)
		loadBarrier.Wait()
		return demoEntity{Value1: "loaded-value"}, nil
	}

	const concurrency = 50
	var wg sync.WaitGroup
	results := make([]*demoEntity, concurrency)
	errs := make([]error, concurrency)
	for i := range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = cut.GetOrSet(ctx, "key1", loader, time.Minute)
		}()
	}
	time.Sleep(50 * time.Millisecond) // let all callers pile up behind the load
	loadBarrier.Done()
	wg.Wait()

	require.EqualValues(t, 1, calls.Load(), "expected exactly one loader call for concurrent misses")
	for i := range concurrency {
		require.Nil(t, errs[i])
		require.NotNil(t, results[i])
		require.EqualValues(t, demoEntity{Value1: "loaded-value"}, *results[i])
	}

	cached, err := cut.Get(ctx, "key1")
	require.Nil(t, err)
	require.NotNil(t, cached)
	require.EqualValues(t, demoEntity{Value1: "loaded-value"}, *cached)
}

func TestMemoryCacheGetOrSetServesFromCache(t *testing.T) {
	ctx := context.TODO()
	var calls int
	cut := NewMemoryCache[demoEntity]()

	loader := func(context.Context) (demoEntity, error) {
		calls++
		return demoEntity{Value1: "loaded-value"}, nil
	}

	for range 3 {
		value, err := cut.GetOrSet(ctx, "key1", loader, time.Minute)
		require.Nil(t, err)
		require.NotNil(t, value)
		require.EqualValues(t, demoEntity{Value1: "loaded-value"}, *value)
	}
	require.Equal(t, 1, calls)
}

func TestMemoryCacheGetOrSetLoadsDifferentKeysIndependently(t *testing.T) {
	ctx := context.Background()
	cut := NewMemoryCache[demoEntity]()
	firstLoadStarted := make(chan struct{})
	releaseFirstLoad := make(chan struct{})
	firstResult := make(chan error, 1)

	go func() {
		_, err := cut.GetOrSet(ctx, "key1", func(context.Context) (demoEntity, error) {
			close(firstLoadStarted)
			<-releaseFirstLoad
			return demoEntity{Value1: "first"}, nil
		}, time.Minute)
		firstResult <- err
	}()
	<-firstLoadStarted

	secondResult := make(chan error, 1)
	go func() {
		_, err := cut.GetOrSet(ctx, "key2", func(context.Context) (demoEntity, error) {
			return demoEntity{Value1: "loaded-value"}, nil
		}, time.Minute)
		secondResult <- err
	}()

	select {
	case err := <-secondResult:
		require.NoError(t, err)
	case <-time.After(time.Second):
		close(releaseFirstLoad)
		<-firstResult
		t.Fatal("loading a different key waited for the first key")
	}
	close(releaseFirstLoad)
	require.NoError(t, <-firstResult)
}

func TestMemoryCacheGetOrSetPropagatesAndDoesNotCacheErrors(t *testing.T) {
	ctx := context.TODO()
	assertFailure := errors.New("loader failed")
	var calls int
	cut := NewMemoryCache[demoEntity]()

	loader := func(context.Context) (demoEntity, error) {
		calls++
		return demoEntity{}, assertFailure
	}

	for range 2 {
		value, err := cut.GetOrSet(ctx, "key1", loader, time.Minute)
		require.ErrorIs(t, err, assertFailure)
		require.Nil(t, value)
	}
	require.Equal(t, 2, calls, "loader errors must not be cached")
}

func TestMemoryCacheGetOrSetSupportsNilValues(t *testing.T) {
	cut := NewMemoryCache[any]()

	value, err := cut.GetOrSet(context.Background(), "nil", func(context.Context) (any, error) {
		return nil, nil
	}, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Nil(t, *value)

	called := false
	value, err = cut.GetOrSet(context.Background(), "nil", func(context.Context) (any, error) {
		called = true
		return "unexpected", nil
	}, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Nil(t, *value)
	require.False(t, called, "a cached nil value must count as a cache hit")
}

func TestGetOrSetRechecksCacheAfterInitialMiss(t *testing.T) {
	const callers = 2
	base := NewMemoryCache[demoEntity]()
	cut := &barrierCache{
		Cache:              base,
		initialReadCount:   callers,
		initialReads:       make(chan struct{}, callers),
		releaseInitialRead: make(chan struct{}),
	}
	results := make(chan getResult, callers)
	var loaderCalls atomic.Int64
	for range callers {
		go func() {
			value, err := cut.GetOrSet(context.Background(), "key", func(context.Context) (demoEntity, error) {
				loaderCalls.Add(1)
				return demoEntity{Value1: "loaded"}, nil
			}, time.Minute)
			results <- getResult{value: value, err: err}
		}()
	}

	for range callers {
		<-cut.initialReads
	}
	require.NoError(t, base.Set(context.Background(), "key", demoEntity{Value1: "already populated"}, time.Minute))
	close(cut.releaseInitialRead)

	for range callers {
		result := <-results
		require.NoError(t, result.err)
		require.NotNil(t, result.value)
		require.Equal(t, "already populated", result.value.Value1)
	}
	require.Zero(t, loaderCalls.Load(), "stale misses must recheck the cache before loading")
}

func TestGetOrSetWaiterCanCancelWithoutCancelingLoadOwner(t *testing.T) {
	cut := NewMemoryCache[demoEntity]()
	ownerCtx, cancelOwner := context.WithCancel(context.Background())
	defer cancelOwner()
	loaderStarted := make(chan struct{})
	ownerResult := make(chan getResult, 1)
	loader := func(ctx context.Context) (demoEntity, error) {
		close(loaderStarted)
		<-ctx.Done()
		return demoEntity{}, ctx.Err()
	}
	go func() {
		value, err := cut.GetOrSet(ownerCtx, "key", loader, time.Minute)
		ownerResult <- getResult{value: value, err: err}
	}()
	<-loaderStarted

	waiterCtx, cancelWaiter := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancelWaiter()
	waiterResult := make(chan getResult, 1)
	go func() {
		value, err := cut.GetOrSet(waiterCtx, "key", loader, time.Minute)
		waiterResult <- getResult{value: value, err: err}
	}()

	select {
	case result := <-waiterResult:
		require.ErrorIs(t, result.err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		cancelOwner()
		<-ownerResult
		<-waiterResult
		t.Fatal("canceled waiter remained blocked on the shared load")
	}

	cancelOwner()
	owner := <-ownerResult
	require.ErrorIs(t, owner.err, context.Canceled)
}

type getResult struct {
	value *demoEntity
	err   error
}

type barrierCache struct {
	Cache[demoEntity]
	group              singleflight.Group
	initialReadCount   int64
	readCount          atomic.Int64
	initialReads       chan struct{}
	releaseInitialRead chan struct{}
}

func (c *barrierCache) Get(ctx context.Context, key string) (*demoEntity, error) {
	if c.readCount.Add(1) <= c.initialReadCount {
		c.initialReads <- struct{}{}
		<-c.releaseInitialRead
		return nil, nil
	}
	return c.Cache.Get(ctx, key)
}

func (c *barrierCache) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (demoEntity, error),
	retention time.Duration,
) (*demoEntity, error) {
	return getOrSet(ctx, c, &c.group, key, loader, retention)
}
