//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

// dialForTests creates a rueidis client that is closed when the test ends.
func dialForTests(t *testing.T, address string) rueidis.Client {
	t.Helper()
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{address},
		Password:    os.Getenv("REDIS_PASSWORD"),
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return client
}

func TestRedisCacheRetentionIntegration(t *testing.T) {
	t.Parallel()
	address := os.Getenv("REDIS_URL")
	if address == "" {
		t.Skip("set REDIS_URL to run Redis retention integration tests")
	}

	cacheInterface, err := NewRedisCache[demoEntity](address, os.Getenv("REDIS_PASSWORD"), "sync-test")
	require.NoError(t, err)
	cache := cacheInterface.(*redisCache[demoEntity])
	defer cache.client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	prefix := t.Name() + "-" + time.Now().Format("150405.000000000")
	defer func() {
		_ = cache.Remove(ctx, prefix+"-sub-millisecond")
		_ = cache.Remove(ctx, prefix+"-expiring")
		_ = cache.Remove(ctx, prefix+"-persistent")
	}()

	require.NoError(t, cache.Set(ctx, prefix+"-sub-millisecond", demoEntity{Value1: "short"}, 500*time.Microsecond))

	require.NoError(t, cache.Set(ctx, prefix+"-expiring", demoEntity{Value1: "expiring"}, 5*time.Second))
	remaining, err := cache.RemainingRetention(ctx, prefix+"-expiring")
	require.NoError(t, err)
	require.Greater(t, remaining, time.Second, "remaining retention should be reported in milliseconds")
	require.LessOrEqual(t, remaining, 5*time.Second)

	require.NoError(t, cache.Set(ctx, prefix+"-persistent", demoEntity{Value1: "persistent"}, 0))
	remaining, err = cache.RemainingRetention(ctx, prefix+"-persistent")
	require.NoError(t, err)
	require.Equal(t, -time.Millisecond, remaining, "Redis uses -1 to indicate a key without an expiry")

	remaining, err = cache.RemainingRetention(ctx, prefix+"-missing")
	require.NoError(t, err)
	require.Equal(t, -2*time.Millisecond, remaining, "Redis uses -2 to indicate a missing key")
}

func TestRedisCacheScanIsolationIntegration(t *testing.T) {
	t.Parallel()
	address := os.Getenv("REDIS_URL")
	if address == "" {
		t.Skip("set REDIS_URL to run Redis SCAN isolation integration tests")
	}

	// A cache name containing a glob character must not pick up keys of
	// similarly-named caches, and vice versa: the SCAN pattern has to be
	// glob-escaped.
	globName := "sync-scan-iso*"
	plainName := "sync-scan-iso"

	globCache := NewRedisCacheWithClient[demoEntity](dialForTests(t, address), globName)
	plainCache := NewRedisCacheWithClient[demoEntity](dialForTests(t, address), plainName)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, globCache.Set(ctx, "entry", demoEntity{Value1: "glob"}, 0))
	require.NoError(t, plainCache.Set(ctx, "entry", demoEntity{Value1: "plain"}, 0))
	defer func() {
		_ = globCache.Remove(ctx, "entry")
		_ = plainCache.Remove(ctx, "entry")
	}()

	globKeys, err := globCache.Keys(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"entry"}, globKeys)

	plainKeys, err := plainCache.Keys(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"entry"}, plainKeys)
}

func TestRedisCacheEntriesBatchedIntegration(t *testing.T) {
	t.Parallel()
	address := os.Getenv("REDIS_URL")
	if address == "" {
		t.Skip("set REDIS_URL to run Redis batched entries integration tests")
	}

	cache := NewRedisCacheWithClient[demoEntity](dialForTests(t, address), "sync-entries-batch")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const entryCount = mgetBatchSize + 42
	keys := make([]string, 0, entryCount)
	for i := range entryCount {
		key := fmt.Sprintf("entry-%04d", i)
		keys = append(keys, key)
		require.NoError(t, cache.Set(ctx, key, demoEntity{Value1: key}, 0))
	}
	defer func() {
		for _, key := range keys {
			_ = cache.Remove(ctx, key)
		}
	}()

	entries, err := cache.Entries(ctx)
	require.NoError(t, err)
	require.Len(t, entries, entryCount)
	for _, key := range keys {
		require.Contains(t, entries, key)
	}

	// Entries must tolerate keys disappearing between the SCAN and the MGET.
	require.NoError(t, cache.Remove(ctx, keys[0]))
	entries, err = cache.Entries(ctx)
	require.NoError(t, err)
	require.Len(t, entries, entryCount-1)
	require.NotContains(t, entries, keys[0])
}
