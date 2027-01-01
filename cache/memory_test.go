//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"math"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"context"

	"github.com/stretchr/testify/require"
)

type demoEntity struct {
	Value1 string `json:"v1"`
	Value2 *string
	Value3 *map[string]string
}

func TestEmptyMemoryCache(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[demoEntity]()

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

func TestPopulatedMemoryCache(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[demoEntity]()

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
	require.NotNil(t, entries)
	require.Equal(t, map[string]demoEntity{
		"key1":  e1,
		"akey2": e2,
	}, entries)

	keys, err := cut.Keys(ctx)
	require.NoError(t, err)
	require.NotNil(t, keys)
	require.Len(t, keys, 2)
	require.Contains(t, keys, "akey2")
	require.Contains(t, keys, "key1")

	values, err := cut.Values(ctx)
	require.NoError(t, err)
	require.NotNil(t, values)
	require.Len(t, values, 2)
	require.Contains(t, values, e1)
	require.Contains(t, values, e2)

	got, err := cut.Get(ctx, "akey2")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, e2, *got)

	err = cut.Remove(ctx, "akey2")
	require.NoError(t, err)

	keys, err = cut.Keys(ctx)
	require.NoError(t, err)
	require.NotNil(t, keys)
	require.Len(t, keys, 1)
	require.Contains(t, keys, "key1")
}

func TestMemoryCacheDeepcopy(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[demoEntity]()

	e1 := demoEntity{
		Value1: "value-for-v1",
		Value2: new("value-for-v2"),
		Value3: new(map[string]string{"mapkey1": "mapvalue1", "mapkey2": "mapvalue2"}),
	}
	err := cut.Set(ctx, "key1", e1, 6*time.Hour)
	require.NoError(t, err)

	e1.Value2 = nil
	(*e1.Value3)["other"] = "stuff"
	err = cut.Set(ctx, "key2", e1, 6*time.Hour)
	require.NoError(t, err)

	e1orig := demoEntity{
		Value1: "value-for-v1",
		Value2: new("value-for-v2"),
		Value3: new(map[string]string{"mapkey1": "mapvalue1", "mapkey2": "mapvalue2"}),
	}
	got, err := cut.Get(ctx, "key1")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, e1orig, *got)

	got, err = cut.Get(ctx, "key2")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, e1, *got)
}

func TestMemoryCacheExpiresEntriesWithRetention(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewMemoryCache[demoEntity]()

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
		entries, err := cut.Entries(ctx)
		require.NoError(t, err)
		require.Len(t, entries, 2)
		require.NotContains(t, entries, "expiring")
		values, err := cut.Values(ctx)
		require.NoError(t, err)
		require.Len(t, values, 2)

		for _, key := range []string{"persistent", "negative"} {
			remaining, err = cut.RemainingRetention(ctx, key)
			require.NoError(t, err)
			require.Equal(t, time.Duration(math.MaxInt64), remaining, "non-positive retention never expires")
		}
	})
}

func TestMemoryCacheSetReplacesRetention(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewMemoryCache[demoEntity]()

		require.NoError(t, cut.Set(ctx, "key", demoEntity{Value1: "first"}, time.Second))
		require.NoError(t, cut.Set(ctx, "key", demoEntity{Value1: "second"}, 0))
		time.Sleep(time.Hour)
		got, err := cut.Get(ctx, "key")
		require.NoError(t, err)
		require.NotNil(t, got, "overwriting without retention removes the expiry")
		require.Equal(t, "second", got.Value1)

		require.NoError(t, cut.Set(ctx, "key", demoEntity{Value1: "third"}, time.Second))
		time.Sleep(time.Second)
		got, err = cut.Get(ctx, "key")
		require.NoError(t, err)
		require.Nil(t, got, "overwriting with retention applies the new expiry")
	})
}

func TestMemoryCacheGetOrSetReloadsExpiredEntries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewMemoryCache[demoEntity]()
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

func TestMemoryCacheSweepsUnreadExpiredEntriesOnWrite(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewMemoryCache[int]().(*memoryCache[int])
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

func TestMemoryCacheWithoutRetentionNeverSweeps(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[int]().(*memoryCache[int])
	for i := range 2 * minSweepWrites {
		require.NoError(t, cut.Set(ctx, strconv.Itoa(i), i, 0))
	}
	require.Zero(t, cut.writesSinceSweep.Load(), "caches without retention skip sweep bookkeeping")
}

func TestMemoryCacheClose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := NewMemoryCache[demoEntity]()
	require.NoError(t, c.Set(ctx, "k", demoEntity{Value1: "v"}, time.Minute))

	// Close is an optional pattern outside the Cache interface:
	// closer, ok := c.(interface{ Close() }); ok { closer.Close() }
	closer, ok := c.(interface{ Close() })
	require.True(t, ok, "the memory backend must support the optional Close pattern")
	closer.Close() // no-op, must not panic and must keep the cache functional

	value, err := c.Get(ctx, "k")
	require.NoError(t, err)
	require.NotNil(t, value)
	require.Equal(t, "v", value.Value1)
}

func TestMemoryCacheByteSliceRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[[]byte]()

	payload := []byte("chart tarball bytes")
	require.NoError(t, cut.Set(ctx, "chart", payload, time.Hour))

	got, err := cut.Get(ctx, "chart")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, payload, *got)

	entries, err := cut.Entries(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{"chart": payload}, entries)

	values, err := cut.Values(ctx)
	require.NoError(t, err)
	require.Equal(t, [][]byte{payload}, values)
}

func TestMemoryCacheByteSliceIsolation(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[[]byte]()

	payload := []byte("original")
	require.NoError(t, cut.Set(ctx, "key", payload, time.Hour))

	// Mutating the caller's slice after Set must not reach the cache.
	payload[0] = 'X'
	got, err := cut.Get(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, []byte("original"), *got, "Set stores a copy of the value")

	// Mutating a value handed out by Get must not reach the cache or other
	// callers.
	(*got)[0] = 'Y'
	other, err := cut.Get(ctx, "key")
	require.NoError(t, err)
	require.Equal(t, []byte("original"), *other, "Get hands out a private copy")
}

func TestMemoryCacheByteSliceNilAndEmpty(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[[]byte]()

	require.NoError(t, cut.Set(ctx, "nil", nil, time.Hour))
	got, err := cut.Get(ctx, "nil")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Nil(t, *got, "a nil byte slice round-trips as nil")

	require.NoError(t, cut.Set(ctx, "empty", []byte{}, time.Hour))
	got, err = cut.Get(ctx, "empty")
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Equal(t, []byte{}, *got, "an empty byte slice round-trips as empty")
}

func TestMemoryCacheByteSliceStoresRawBytes(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	cut := NewMemoryCache[[]byte]().(*memoryCache[[]byte])

	payload := []byte{0x01, 0x02, 0x03}
	require.NoError(t, cut.Set(ctx, "raw", payload, time.Hour))

	cut.store.Range(func(_, value any) bool {
		entry, ok := value.(*storedEntry[any])
		require.True(t, ok)
		stored, ok := entry.value.([]byte)
		require.True(t, ok, "byte slices are stored raw, not base64-encoded as JSON")
		require.Equal(t, payload, stored)
		return true
	})
}

func TestMemoryCacheGetOrSetByteSlice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx := context.TODO()
		cut := NewMemoryCache[[]byte]()
		loads := 0
		loader := func(context.Context) ([]byte, error) {
			loads++
			return []byte("loaded bytes"), nil
		}

		for range 2 {
			got, err := cut.GetOrSet(ctx, "key", loader, time.Minute)
			require.NoError(t, err)
			require.Equal(t, []byte("loaded bytes"), *got)
		}
		require.Equal(t, 1, loads, "a live entry is served from the cache")

		time.Sleep(time.Minute)
		_, err := cut.GetOrSet(ctx, "key", loader, time.Minute)
		require.NoError(t, err)
		require.Equal(t, 2, loads, "an expired entry is loaded again")
	})
}
