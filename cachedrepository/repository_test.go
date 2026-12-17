package cachedrepository

import (
	"context"
	"testing"

	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/stretchr/testify/require"
)

func TestCreateWritesThroughToRepositoryAndCache(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	memCache := cache.NewMemoryCache[demoEntity]()
	recLock := newRecordingLocker()
	hooks := &recordingHooks{}

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), recLock, hooks)

	err := cr.Create(ctx, "name1", demoEntity{Value1: "v1", Value2: 1}, nil)
	require.NoError(t, err)

	// repository was written
	entity, err := repo.Read(ctx, "name1")
	require.NoError(t, err)
	require.Equal(t, demoEntity{Value1: "v1", Value2: 1}, entity)

	// cache was populated
	cached, err := memCache.Get(ctx, "name1")
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, demoEntity{Value1: "v1", Value2: 1}, *cached)

	// hooks fired
	require.Equal(t, []string{"name1"}, hooks.created)
	require.Equal(t, []string{"name1"}, hooks.cacheAdds)

	// lock was taken with the composed key
	require.Equal(t, []string{"test-name1-locker"}, recLock.lockedKeys())
}

func TestCreateWithFailingRepository(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.createErr = context.DeadlineExceeded
	memCache := newFakeCache()

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	err := cr.Create(ctx, "name1", demoEntity{}, nil)
	require.Error(t, err)
	require.Empty(t, mustKeys(t, ctx, memCache))
}

func TestUpdateWithHashMismatchReconcilesCache(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "original", Value2: 1}
	memCache := newFakeCache()
	hooks := &recordingHooks{}

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, hooks)

	// prime the cache with a stale entity
	require.NoError(t, memCache.Set(ctx, "name1", demoEntity{Value1: "stale", Value2: 99}, 0))

	// update with a wrong hash must fail and trigger reconciliation
	err := cr.Update(ctx, "name1", demoEntity{Value1: "new", Value2: 2}, "wronghash", nil)
	require.Error(t, err)

	var mismatch ErrHashMismatch
	require.ErrorAs(t, err, &mismatch)

	// after the failed update the cache was reconciled to the repository state
	cached, err := memCache.Get(ctx, "name1")
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, demoEntity{Value1: "original", Value2: 1}, *cached)
}

func TestUpdateWithMatchingHashSucceeds(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "original", Value2: 1}
	memCache := newFakeCache()
	hooks := &recordingHooks{}

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, hooks)

	// compute the correct hash by reading the entity first
	_, hash, err := cr.Read(ctx, "name1")
	require.NoError(t, err)

	err = cr.Update(ctx, "name1", demoEntity{Value1: "changed", Value2: 2}, hash, nil)
	require.NoError(t, err)

	entity, err := repo.Read(ctx, "name1")
	require.NoError(t, err)
	require.Equal(t, demoEntity{Value1: "changed", Value2: 2}, entity)

	cached, err := memCache.Get(ctx, "name1")
	require.NoError(t, err)
	require.NotNil(t, cached)
	require.Equal(t, demoEntity{Value1: "changed", Value2: 2}, *cached)

	require.Equal(t, []string{"name1"}, hooks.updated)
	// the cache entry was absent before the update, so the hook is "added"
	require.Equal(t, []string{"name1"}, hooks.cacheAdds)
}

func TestUpdateWithUnchangedEntityIsNoOp(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "original", Value2: 1}
	memCache := newFakeCache()

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	// populate cache with the current state
	require.NoError(t, memCache.Set(ctx, "name1", demoEntity{Value1: "original", Value2: 1}, 0))

	// updating with an identical entity must be a no-op
	err := cr.Update(ctx, "name1", demoEntity{Value1: "original", Value2: 1}, "irrelevant", nil)
	require.NoError(t, err)

	// repository must not have been touched
	entity, err := repo.Read(ctx, "name1")
	require.NoError(t, err)
	require.Equal(t, demoEntity{Value1: "original", Value2: 1}, entity)
}

func TestReadReconcilesOnCacheMiss(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "v1", Value2: 1}
	memCache := newFakeCache()

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	entity, hash, err := cr.Read(ctx, "name1")
	require.NoError(t, err)
	require.Equal(t, demoEntity{Value1: "v1", Value2: 1}, entity)
	require.NotEmpty(t, hash)

	// the entity is now cached
	cached, err := memCache.Get(ctx, "name1")
	require.NoError(t, err)
	require.NotNil(t, cached)
}

func TestReadMissingEntityReturnsNotFound(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	memCache := newFakeCache()

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	_, _, err := cr.Read(ctx, "ghost")
	require.Error(t, err)

	var notFound ErrRepositoryEntityNotFound
	require.ErrorAs(t, err, &notFound)
}

func TestDeleteRemovesFromRepositoryAndCache(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "v1", Value2: 1}
	memCache := newFakeCache()
	require.NoError(t, memCache.Set(ctx, "name1", demoEntity{Value1: "v1", Value2: 1}, 0))
	hooks := &recordingHooks{}

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, hooks)

	err := cr.Delete(ctx, "name1", nil)
	require.NoError(t, err)

	require.Empty(t, repo.keys())

	cached, err := memCache.Get(ctx, "name1")
	require.NoError(t, err)
	require.Nil(t, cached)

	require.Equal(t, []string{"name1"}, hooks.deleted)
	require.Equal(t, []string{"name1"}, hooks.cacheRem)
}

func TestReconcileAllSynchronisesBothDirections(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["in-repo"] = demoEntity{Value1: "a", Value2: 1}
	repo.data["changed"] = demoEntity{Value1: "b", Value2: 2}
	memCache := newFakeCache()
	// stale entry that no longer exists in the repository
	require.NoError(t, memCache.Set(ctx, "removed", demoEntity{Value1: "c", Value2: 3}, 0))
	// outdated entry
	require.NoError(t, memCache.Set(ctx, "changed", demoEntity{Value1: "old", Value2: 99}, 0))

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	err := cr.ReconcileAll(ctx)
	require.NoError(t, err)

	entries, err := memCache.Entries(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]demoEntity{
		"in-repo": {Value1: "a", Value2: 1},
		"changed": {Value1: "b", Value2: 2},
	}, entries)
}

func TestReadAllReconcilesWhenCacheEmpty(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	repo.data["name1"] = demoEntity{Value1: "v1", Value2: 1}
	repo.data["name2"] = demoEntity{Value1: "v2", Value2: 2}
	memCache := newFakeCache()

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	entries, err := cr.ReadAll(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]demoEntity{
		"name1": {Value1: "v1", Value2: 1},
		"name2": {Value1: "v2", Value2: 2},
	}, entries)
}

func TestReadAllServesFromCacheWithoutTouchingRepository(t *testing.T) {
	ctx := context.TODO()
	repo := newFakeRepository()
	memCache := newFakeCache()
	require.NoError(t, memCache.Set(ctx, "cached", demoEntity{Value1: "v", Value2: 1}, 0))

	cr := NewCachedRepository("test", repo, memCache, NewNoProcessor[demoEntity](), nil, nil)

	entries, err := cr.ReadAll(ctx)
	require.NoError(t, err)
	require.Equal(t, map[string]demoEntity{
		"cached": {Value1: "v", Value2: 1},
	}, entries)

	// repository is empty; if it had been touched, ReconcileAll would have
	// removed the cached entry
	require.Empty(t, repo.keys())
	cached, err := memCache.Get(ctx, "cached")
	require.NoError(t, err)
	require.NotNil(t, cached)
}

func mustKeys(t *testing.T, ctx context.Context, c interface {
	Keys(ctx context.Context) ([]string, error)
}) []string {
	t.Helper()
	keys, err := c.Keys(ctx)
	require.NoError(t, err)
	return keys
}
