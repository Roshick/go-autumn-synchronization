package cachedrepository

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/Roshick/go-autumn-synchronization/locker"
)

type demoEntity struct {
	Value1 string `json:"v1"`
	Value2 int    `json:"v2"`
}

// fakeRepository implements Repository[demoEntity, struct{}] in memory.
type fakeRepository struct {
	mu   sync.Mutex
	data map[string]demoEntity

	// optional error injection
	createErr error
	readErr   error
	updateErr error
	deleteErr error
}

func newFakeRepository() *fakeRepository {
	return &fakeRepository{data: make(map[string]demoEntity)}
}

func (r *fakeRepository) Create(
	_ context.Context,
	name string,
	entity demoEntity,
	_ *struct{},
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.createErr != nil {
		return r.createErr
	}
	r.data[name] = entity
	return nil
}

func (r *fakeRepository) ReadAll(
	_ context.Context,
) (map[string]demoEntity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return nil, r.readErr
	}
	result := make(map[string]demoEntity, len(r.data))
	for k, v := range r.data {
		result[k] = v
	}
	return result, nil
}

func (r *fakeRepository) Read(
	_ context.Context,
	name string,
) (demoEntity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.readErr != nil {
		return *new(demoEntity), r.readErr
	}
	entity, ok := r.data[name]
	if !ok {
		return *new(demoEntity), NewErrRepositoryEntityNotFound(name)
	}
	return entity, nil
}

func (r *fakeRepository) Update(
	_ context.Context,
	name string,
	entity demoEntity,
	_ *struct{},
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.updateErr != nil {
		return r.updateErr
	}
	if _, ok := r.data[name]; !ok {
		return NewErrRepositoryEntityNotFound(name)
	}
	r.data[name] = entity
	return nil
}

func (r *fakeRepository) Delete(
	_ context.Context,
	name string,
	_ *struct{},
) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.deleteErr != nil {
		return r.deleteErr
	}
	delete(r.data, name)
	return nil
}

func (r *fakeRepository) keys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(r.data))
	for k := range r.data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// fakeCache implements cache.Cache[demoEntity] backed by a map.
type fakeCache struct {
	mu   sync.Mutex
	data map[string]demoEntity

	// optional error injection
	setErr    error
	getErr    error
	removeErr error
}

func newFakeCache() *fakeCache {
	return &fakeCache{data: make(map[string]demoEntity)}
}

func (c *fakeCache) Entries(
	_ context.Context,
) (map[string]demoEntity, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	result := make(map[string]demoEntity, len(c.data))
	for k, v := range c.data {
		result[k] = v
	}
	return result, nil
}

func (c *fakeCache) Keys(
	_ context.Context,
) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]string, 0, len(c.data))
	for k := range c.data {
		keys = append(keys, k)
	}
	return keys, nil
}

func (c *fakeCache) Values(
	_ context.Context,
) ([]demoEntity, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	values := make([]demoEntity, 0, len(c.data))
	for _, v := range c.data {
		values = append(values, v)
	}
	return values, nil
}

func (c *fakeCache) Set(
	_ context.Context,
	key string,
	value demoEntity,
	_ time.Duration,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.setErr != nil {
		return c.setErr
	}
	c.data[key] = value
	return nil
}

func (c *fakeCache) Get(
	_ context.Context,
	key string,
) (*demoEntity, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.getErr != nil {
		return nil, c.getErr
	}
	entity, ok := c.data[key]
	if !ok {
		return nil, nil
	}
	return &entity, nil
}

func (c *fakeCache) Remove(
	_ context.Context,
	key string,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.removeErr != nil {
		return c.removeErr
	}
	delete(c.data, key)
	return nil
}

func (c *fakeCache) RemainingRetention(
	_ context.Context,
	_ string,
) (time.Duration, error) {
	return time.Duration(0), nil
}

var _ cache.Cache[demoEntity] = &fakeCache{}

// recordingLocker is a no-op locker that records the keys it was asked for.
type recordingLocker struct {
	mu    sync.Mutex
	keys  []string
	inner locker.Locker
}

func newRecordingLocker() *recordingLocker {
	return &recordingLocker{inner: locker.NewMemoryLocker()}
}

func (l *recordingLocker) ObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, error) {
	l.mu.Lock()
	l.keys = append(l.keys, key)
	l.mu.Unlock()
	return l.inner.ObtainLock(ctx, key)
}

func (l *recordingLocker) lockedKeys() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	keys := make([]string, len(l.keys))
	copy(keys, l.keys)
	return keys
}

// recordingHooks records all hook invocations.
type recordingHooks struct {
	mu sync.Mutex

	created   []string
	updated   []string
	deleted   []string
	cacheAdds []string
	cacheUpd  []string
	cacheRem  []string

	// optional error injection
	failCreated bool
	failUpdated bool
	failDeleted bool
	failCache   bool
}

func (h *recordingHooks) OnRepositoryEntityCreated(
	_ context.Context,
	name string,
	_ demoEntity,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failCreated {
		return errors.New("hook failure")
	}
	h.created = append(h.created, name)
	return nil
}

func (h *recordingHooks) OnRepositoryEntityUpdated(
	_ context.Context,
	name string,
	_ demoEntity,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failUpdated {
		return errors.New("hook failure")
	}
	h.updated = append(h.updated, name)
	return nil
}

func (h *recordingHooks) OnRepositoryEntityDeleted(
	_ context.Context,
	name string,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failDeleted {
		return errors.New("hook failure")
	}
	h.deleted = append(h.deleted, name)
	return nil
}

func (h *recordingHooks) OnCacheEntityAdded(
	_ context.Context,
	name string,
	_ demoEntity,
	_ CacheActionCause,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failCache {
		return errors.New("hook failure")
	}
	h.cacheAdds = append(h.cacheAdds, name)
	return nil
}

func (h *recordingHooks) OnCacheEntityUpdated(
	_ context.Context,
	name string,
	_ demoEntity,
	_ CacheActionCause,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failCache {
		return errors.New("hook failure")
	}
	h.cacheUpd = append(h.cacheUpd, name)
	return nil
}

func (h *recordingHooks) OnCacheEntityRemoved(
	_ context.Context,
	name string,
	_ CacheActionCause,
) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.failCache {
		return errors.New("hook failure")
	}
	h.cacheRem = append(h.cacheRem, name)
	return nil
}

var _ Hooks[demoEntity] = &recordingHooks{}
