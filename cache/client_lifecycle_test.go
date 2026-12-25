//nolint:testpackage // the tests exercise unexported internals of the cache package
package cache

import (
	"context"
	"testing"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
)

// fakeRedisClient records Close calls. Only the methods used by the cache
// lifecycle code are overridden; the embedded interface stays nil.
type fakeRedisClient struct {
	rueidis.Client

	closeCount int
}

func (f *fakeRedisClient) Close() {
	f.closeCount++
}

func TestRedisCacheWithClientKeepsCallerClientOpen(t *testing.T) {
	t.Parallel()
	fake := &fakeRedisClient{}

	cut := NewRedisCacheWithClient[demoEntity](fake, "injected")
	rc, ok := cut.(*redisCache[demoEntity])
	require.True(t, ok)
	require.Same(t, fake, rc.client, "the injected client must be the one in use")
	require.False(t, rc.ownsClient)

	// The concrete backend satisfies the optional Close() pattern.
	closer, ok := any(cut).(interface{ Close() })
	require.True(t, ok)
	closer.Close()
	closer.Close() // repeated Close must be safe
	require.Zero(t, fake.closeCount, "a caller-owned client must not be closed")
}

func TestRedisCacheCloseClosesOwnedClientExactlyOnce(t *testing.T) {
	t.Parallel()
	fake := &fakeRedisClient{}
	cut := &redisCache[demoEntity]{
		client:     fake,
		key:        "owned",
		ownsClient: true,
	}

	cut.Close()
	cut.Close()
	require.Equal(t, 1, fake.closeCount, "an owned client is closed exactly once")
}

func TestMemoryCacheCloseIsNoOp(t *testing.T) {
	t.Parallel()
	cut := NewMemoryCache[demoEntity]()
	closer, ok := any(cut).(interface{ Close() })
	require.True(t, ok)
	closer.Close()
	closer.Close()

	// The cache keeps working after Close.
	require.NoError(t, cut.Set(context.Background(), "k", demoEntity{Value1: "v"}, 0))
	value, err := cut.Get(context.Background(), "k")
	require.NoError(t, err)
	require.NotNil(t, value)
}
