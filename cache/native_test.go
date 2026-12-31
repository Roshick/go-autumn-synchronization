//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"context"
	"math"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// nonJSONEntity contains fields that encoding/json cannot marshal, proving
// the native cache stores values without a JSON round trip.
type nonJSONEntity struct {
	Ch   chan struct{}
	Fn   func()
	Name string
}

func TestEmptyNativeCache(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[demoEntity]()

	entries, err := cut.Entries(ctx)
	require.NoError(t, err)
	require.NotNil(t, entries)
	require.Empty(t, entries)

	keys, err := cut.Keys(ctx)
	require.NoError(t, err)
	require.NotNil(t, keys)
	require.Empty(t, keys)

	values, err := cut.Values(ctx)
	require.NoError(t, err)
	require.NotNil(t, values)
	require.Empty(t, values)

	got, err := cut.Get(ctx, "non-existing-key")
	require.NoError(t, err)
	require.Nil(t, got)
}

func TestPopulatedNativeCache(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[demoEntity]()

	e1 := demoEntity{
		Value1: "value-for-v1",
		Value2: new("value-for-v2"),
		Value3: new(map[string]string{"mapkey1": "mapvalue1", "mapkey2": "mapvalue2"}),
	}
	err := cut.Set(ctx, "key1", e1, 6*time.Hour)
	require.NoError(t, err)

	e2 := demoEntity{
		Value1: "e2-value-for-v1",
		Value2: new("e2-value-for-v2"),
		Value3: new(map[string]string{"mapkey1": "e2-mapvalue1", "mapkey2": "e2-mapvalue2"}),
	}
	err = cut.Set(ctx, "akey2", e2, 6*time.Hour)
	require.NoError(t, err)

	entries, err := cut.Entries(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]demoEntity{"key1": e1, "akey2": e2}, entries)

	keys, err := cut.Keys(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"key1", "akey2"}, keys)

	values, err := cut.Values(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []demoEntity{e1, e2}, values)

	got, err := cut.Get(ctx, "akey2")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, e2, *got)

	err = cut.Remove(ctx, "akey2")
	require.NoError(t, err)

	keys, err = cut.Keys(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"key1"}, keys)
}

func TestNativeCacheStoresValuesWithoutJSONRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[nonJSONEntity]()

	// The memory cache would fail to store this value at all.
	channel := make(chan struct{})
	e := nonJSONEntity{Ch: channel, Fn: func() {}, Name: "native"}
	require.NoError(t, cut.Set(ctx, "key", e, time.Hour))

	got, err := cut.Get(ctx, "key")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, "native", got.Name)
	// identity: the very same channel is handed back (reflect.DeepEqual on
	// channels is pointer identity); functions are only checked to survive
	require.Equal(t, channel, got.Ch)
	require.NotNil(t, got.Fn)
}

func TestNativeCacheGetHandsOutValueCopies(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[demoEntity]()

	e := demoEntity{Value1: "original", Value2: new("v2")}
	require.NoError(t, cut.Set(ctx, "key", e, time.Hour))

	got, err := cut.Get(ctx, "key")
	require.NoError(t, err)
	require.NotNil(t, got)
	got.Value1 = "mutated"
	*got.Value2 = "mutated-v2"

	// the contract: scalar fields of the handed-out copy are isolated from the
	// cache; reference fields are shared (documented immutability contract)
	again, err := cut.Get(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, "original", again.Value1)
	require.Equal(t, "mutated-v2", *again.Value2)
}

func TestNativeCacheExpiresEntriesWithRetention(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewNativeCache[demoEntity]()

		require.NoError(t, cut.Set(ctx, "expiring", demoEntity{Value1: "expiring"}, time.Minute))
		require.NoError(t, cut.Set(ctx, "persistent", demoEntity{Value1: "persistent"}, 0))
		require.NoError(t, cut.Set(ctx, "negative", demoEntity{Value1: "negative"}, -time.Second))

		time.Sleep(time.Minute - time.Second)
		got, err := cut.Get(ctx, "expiring")
		require.NoError(t, err)
		require.NotNil(t, got)
		require.Equal(t, "expiring", got.Value1)
		remaining, err := cut.RemainingRetention(ctx, "expiring")
		require.NoError(t, err)
		require.Equal(t, time.Second, remaining)

		time.Sleep(time.Second)
		got, err = cut.Get(ctx, "expiring")
		require.NoError(t, err)
		require.Nil(t, got, "an entry expires once its retention has elapsed")
		remaining, err = cut.RemainingRetention(ctx, "expiring")
		require.NoError(t, err)
		require.Zero(t, remaining)

		keys, err := cut.Keys(ctx)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"persistent", "negative"}, keys)

		for _, key := range []string{"persistent", "negative"} {
			remaining, err = cut.RemainingRetention(ctx, key)
			require.NoError(t, err)
			require.Equal(t, time.Duration(math.MaxInt64), remaining, "non-positive retention never expires")
		}
	})
}

func TestNativeCacheGetOrSetReloadsExpiredEntries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewNativeCache[demoEntity]()
		loads := 0
		loader := func(context.Context) (demoEntity, error) {
			loads++
			return demoEntity{Value1: "loaded"}, nil
		}

		for range 2 {
			got, err := cut.GetOrSet(ctx, "key", loader, 30*time.Second)
			require.NoError(t, err)
			require.Equal(t, "loaded", got.Value1)
		}
		require.Equal(t, 1, loads, "a live entry is served from the cache")

		time.Sleep(30 * time.Second)
		_, err := cut.GetOrSet(ctx, "key", loader, 30*time.Second)
		require.NoError(t, err)
		require.Equal(t, 2, loads, "an expired entry is loaded again")
	})
}

func TestNativeCacheGetOrSetDeduplicates(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[demoEntity]()
	loads := 0
	release := make(chan struct{})
	loader := func(ctx context.Context) (demoEntity, error) {
		loads++
		select {
		case <-release:
		case <-ctx.Done():
		}
		return demoEntity{Value1: "loaded"}, nil
	}

	const callers = 16
	results := make(chan demoEntity, callers)
	errs := make(chan error, callers)
	for range callers {
		go func() {
			got, err := cut.GetOrSet(ctx, "key", loader, time.Minute)
			if err != nil {
				errs <- err
				return
			}
			results <- *got
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(release)

	for range callers {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case got := <-results:
			require.Equal(t, "loaded", got.Value1)
		}
	}
	require.Equal(t, 1, loads, "concurrent misses share a single load")
}

func TestNativeCacheSweepsUnreadExpiredEntriesOnWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewNativeCache[int]().(*nativeCache[int])
		stored := func() int {
			count := 0
			cut.store.Range(func(any, any) bool {
				count++
				return true
			})
			return count
		}

		for i := range 1000 {
			require.NoError(t, cut.Set(ctx, "stale-"+strconv.Itoa(i), i, time.Second))
		}
		time.Sleep(time.Second)

		for i := range 1000 {
			require.NoError(t, cut.Set(ctx, "fresh-"+strconv.Itoa(i), i, time.Minute))
		}
		require.LessOrEqual(
			t,
			stored(),
			1000+minSweepWrites,
			"expired entries that are never read again are removed by writes",
		)

		for i := range 1000 {
			got, err := cut.Get(ctx, "fresh-"+strconv.Itoa(i))
			require.NoError(t, err)
			require.NotNil(t, got, "sweeps keep live entries")
		}
	})
}

func TestNativeCacheWithoutRetentionNeverSweeps(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewNativeCache[int]().(*nativeCache[int])
	for i := range 2 * minSweepWrites {
		require.NoError(t, cut.Set(ctx, strconv.Itoa(i), i, 0))
	}
	require.Zero(t, cut.writesSinceSweep.Load(), "caches without retention skip sweep bookkeeping")
}

func TestNativeCacheClose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := NewNativeCache[demoEntity]()
	require.NoError(t, c.Set(ctx, "k", demoEntity{Value1: "v"}, time.Minute))

	closer, ok := c.(interface{ Close() })
	require.True(t, ok, "the native backend must support the optional Close pattern")
	closer.Close() // no-op, must not panic and must keep the cache functional

	value, err := c.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "v", value.Value1)
}
