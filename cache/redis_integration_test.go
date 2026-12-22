//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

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
