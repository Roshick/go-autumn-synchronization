//nolint:testpackage // the tests exercise unexported internals of the periodictask package
package periodictask

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Roshick/go-autumn-synchronization/locker"
)

type fakeCoordinator struct {
	mu               sync.Mutex
	lastRun          map[string]time.Time
	updated          []string
	contexts         []context.Context
	lockReleaseCount int
	lockErr          error
	inner            locker.Locker
}

func newFakeCoordinator() *fakeCoordinator {
	return &fakeCoordinator{
		lastRun: make(map[string]time.Time),
		inner:   locker.NewMemoryLocker(),
	}
}

func (c *fakeCoordinator) LastRunTimestamp(ctx context.Context, key string) (*time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.contexts = append(c.contexts, ctx)
	t, ok := c.lastRun[key]
	if !ok {
		//nolint:nilnil // a missing timestamp means "never run" and is not an error
		return nil, nil
	}
	return &t, nil
}

func (c *fakeCoordinator) UpdateLastRunTimestamp(ctx context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.contexts = append(c.contexts, ctx)
	c.lastRun[key] = time.Now()
	c.updated = append(c.updated, key)
	return nil
}

func (c *fakeCoordinator) setLastRun(key string, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastRun[key] = t
}

func (c *fakeCoordinator) updates() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.updated...)
}

func (c *fakeCoordinator) observedContexts() []context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]context.Context(nil), c.contexts...)
}

func (c *fakeCoordinator) releases() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lockReleaseCount
}

func (c *fakeCoordinator) ObtainLock(ctx context.Context, key string) (context.Context, context.CancelFunc, error) {
	if c.lockErr != nil {
		return nil, nil, c.lockErr
	}
	lockCtx, release, err := c.inner.ObtainLock(ctx, key)
	if err != nil {
		return nil, nil, err
	}
	return lockCtx, func() {
		c.mu.Lock()
		c.lockReleaseCount++
		c.mu.Unlock()
		release()
	}, nil
}

func TestCreateDefaultConfig(t *testing.T) {
	t.Parallel()
	config := CreateDefaultConfig()
	require.Equal(t, 60*time.Minute, config.TaskInterval)
	require.Equal(t, 10*time.Minute, config.TaskTimeout)
	require.Equal(t, 10*time.Second, config.RunnerFrequency)
}

func TestPerformTaskRunsWhenNeverRunBefore(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	coordinator := newFakeCoordinator()
	var calls int
	var callMu sync.Mutex
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { callMu.Lock(); calls++; callMu.Unlock(); return nil },
		config:   Config{TaskInterval: time.Minute, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(ctx)

	callMu.Lock()
	require.Equal(t, 1, calls)
	callMu.Unlock()
	require.Equal(t, []string{"task"}, coordinator.updates())
}

func TestPerformTaskSkipsWhenWithinInterval(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	coordinator := newFakeCoordinator()
	coordinator.setLastRun("task", time.Now())
	var calls int
	var callMu sync.Mutex
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { callMu.Lock(); calls++; callMu.Unlock(); return nil },
		config:   Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(ctx)

	callMu.Lock()
	require.Equal(t, 0, calls)
	callMu.Unlock()
	require.Empty(t, coordinator.updates())
}

func TestPerformTaskRunsWhenIntervalElapsed(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	coordinator := newFakeCoordinator()
	coordinator.setLastRun("task", time.Now().Add(-2*time.Hour))
	var calls int
	var callMu sync.Mutex
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { callMu.Lock(); calls++; callMu.Unlock(); return nil },
		config:   Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(ctx)

	callMu.Lock()
	require.Equal(t, 1, calls)
	callMu.Unlock()
	require.Equal(t, []string{"task"}, coordinator.updates())
}

func TestPerformTaskFailureDoesNotUpdateTimestamp(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	coordinator := newFakeCoordinator()
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { return context.DeadlineExceeded },
		config:   Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(ctx)

	require.Empty(t, coordinator.updates())
}

func TestPerformTaskPassesLockContextToTaskAndCoordinator(t *testing.T) {
	t.Parallel()
	coordinator := newFakeCoordinator()
	taskContexts := make(chan context.Context, 1)
	runner := &PeriodicSingleTaskRunner{
		taskKey: "task",
		taskFunc: func(ctx context.Context) error {
			taskContexts <- ctx
			return nil
		},
		config: Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(context.Background())

	for _, ctx := range append(coordinator.observedContexts(), <-taskContexts) {
		_, ok := ctx.Deadline()
		require.True(t, ok, "task and timestamp operations must receive the lock-scoped timeout context")
	}
	require.Equal(t, 1, coordinator.releases())
}

func TestPerformTaskUsesTimeoutAndReleasesLockOnError(t *testing.T) {
	t.Parallel()
	coordinator := newFakeCoordinator()
	taskStarted := make(chan context.Context, 1)
	runner := &PeriodicSingleTaskRunner{
		taskKey: "task",
		taskFunc: func(ctx context.Context) error {
			taskStarted <- ctx
			<-ctx.Done()
			return ctx.Err()
		},
		config: Config{TaskInterval: time.Hour, TaskTimeout: 25 * time.Millisecond, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	parentCtx, cancelParent := context.WithCancel(context.Background())
	defer cancelParent()
	performDone := make(chan struct{})
	go func() {
		runner.performTask(parentCtx)
		close(performDone)
	}()

	var taskCtx context.Context
	select {
	case taskCtx = <-taskStarted:
	case <-time.After(time.Second):
		t.Fatal("periodic task did not start")
	}
	_, hasDeadline := taskCtx.Deadline()
	require.True(t, hasDeadline, "task context must carry TaskTimeout")

	select {
	case <-performDone:
	case <-time.After(time.Second):
		cancelParent()
		select {
		case <-performDone:
		case <-time.After(time.Second):
		}
		t.Fatal("periodic task did not stop at TaskTimeout")
	}
	require.ErrorIs(t, taskCtx.Err(), context.DeadlineExceeded)
	require.Equal(t, 1, coordinator.releases(), "the acquired lock must be released after task failure")
}

func TestPerformTaskReleasesLockOnSuccess(t *testing.T) {
	t.Parallel()
	coordinator := newFakeCoordinator()
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { return nil },
		config:   Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(context.Background())

	require.Equal(t, 1, coordinator.releases())
}

func TestPerformTaskSkipsWhenLockCannotBeObtained(t *testing.T) {
	t.Parallel()
	ctx := context.TODO()
	coordinator := newFakeCoordinator()
	coordinator.lockErr = context.DeadlineExceeded
	var calls int
	var callMu sync.Mutex
	runner := &PeriodicSingleTaskRunner{
		taskKey:  "task",
		taskFunc: func(context.Context) error { callMu.Lock(); calls++; callMu.Unlock(); return nil },
		config:   Config{TaskInterval: time.Hour, TaskTimeout: time.Minute, RunnerFrequency: time.Minute},
	}
	runner.coordinator = coordinator

	runner.performTask(ctx)

	callMu.Lock()
	require.Equal(t, 0, calls)
	callMu.Unlock()
	require.Empty(t, coordinator.updates())
}

func TestRunnerTerminatesOnContextCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.TODO())
	coordinator := newFakeCoordinator()
	runner := NewSingleTaskRunner(
		ctx,
		"task",
		func(context.Context) error { return nil },
		coordinator,
		&Config{TaskInterval: time.Millisecond, TaskTimeout: time.Second, RunnerFrequency: time.Millisecond},
	)

	// the runner should be running, so Done must not be closed yet
	select {
	case <-runner.Done():
		t.Fatal("runner terminated before the context was canceled")
	default:
	}

	cancel()
	require.Eventually(t, func() bool {
		select {
		case <-runner.Done():
			return true
		default:
			return false
		}
	}, 2*time.Second, 5*time.Millisecond)
}
