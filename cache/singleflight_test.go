package cache

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSingleflightCacheGetOrSetDeduplicates(t *testing.T) {
	ctx := context.TODO()
	var calls atomic.Int64
	var loadBarrier sync.WaitGroup
	loadBarrier.Add(1)
	cut := NewSingleflightCache(NewMemoryCache[demoEntity]())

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

func TestSingleflightCacheGetOrSetServesFromCache(t *testing.T) {
	ctx := context.TODO()
	var calls int
	cut := NewSingleflightCache(NewMemoryCache[demoEntity]())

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

func TestSingleflightCacheGetOrSetLoadsDifferentKeysIndependently(t *testing.T) {
	ctx := context.TODO()
	var calls int
	cut := NewSingleflightCache(NewMemoryCache[demoEntity]())

	loader := func(_ context.Context) (demoEntity, error) {
		calls++
		return demoEntity{Value1: "loaded-value"}, nil
	}

	for _, key := range []string{"key1", "key2"} {
		value, err := cut.GetOrSet(ctx, key, loader, time.Minute)
		require.Nil(t, err)
		require.NotNil(t, value)
	}
	require.Equal(t, 2, calls)
}

func TestSingleflightCacheGetOrSetPropagatesAndDoesNotCacheErrors(t *testing.T) {
	ctx := context.TODO()
	assertFailure := errors.New("loader failed")
	var calls int
	cut := NewSingleflightCache(NewMemoryCache[demoEntity]())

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

func TestSingleflightCacheDelegatesCacheMethods(t *testing.T) {
	ctx := context.TODO()
	inner := NewMemoryCache[demoEntity]()
	cut := NewSingleflightCache(inner)

	err := cut.Set(ctx, "key1", demoEntity{Value1: "value"}, time.Minute)
	require.Nil(t, err)

	got, err := inner.Get(ctx, "key1")
	require.Nil(t, err)
	require.NotNil(t, got)
	require.EqualValues(t, demoEntity{Value1: "value"}, *got)

	keys, err := cut.Keys(ctx)
	require.Nil(t, err)
	require.Equal(t, []string{"key1"}, keys)

	values, err := cut.Values(ctx)
	require.Nil(t, err)
	require.Len(t, values, 1)

	entries, err := cut.Entries(ctx)
	require.Nil(t, err)
	require.Len(t, entries, 1)

	retention, err := cut.RemainingRetention(ctx, "key1")
	require.Nil(t, err)
	require.NotZero(t, retention)

	err = cut.Remove(ctx, "key1")
	require.Nil(t, err)

	got, err = cut.Get(ctx, "key1")
	require.Nil(t, err)
	require.Nil(t, got)
}
