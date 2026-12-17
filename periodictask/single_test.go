package periodictask

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Roshick/go-autumn-synchronisation/locker"
	"github.com/stretchr/testify/require"
)

type fakeCoordinator struct {
	mu      sync.Mutex
	lastRun map[string]time.Time
	updated []string
	lockErr error
	inner   locker.Locker
}

func newFakeCoordinator() *fakeCoordinator {
	return &fakeCoordinator{
		lastRun: make(map[string]time.Time),
		inner:   locker.NewMemoryLocker(),
	}
}

func (c *fakeCoordinator) LastRunTimestamp(_ context.Context, key string) (*time.Time, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.lastRun[key]
	if !ok {
		return nil, nil
	}
	return &t, nil
}

func (c *fakeCoordinator) UpdateLastRunTimestamp(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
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

func (c *fakeCoordinator) ObtainLock(ctx context.Context, key string) (context.Context, context.CancelFunc, error) {
	if c.lockErr != nil {
		return nil, nil, c.lockErr
	}
	return c.inner.ObtainLock(ctx, key)
}

func TestCreateDefaultConfig(t *testing.T) {
	config := CreateDefaultConfig()
	require.Equal(t, 60*time.Minute, config.TaskInterval)
	require.Equal(t, 10*time.Minute, config.TaskTimeout)
	require.Equal(t, 10*time.Second, config.RunnerFrequency)
}

func TestPerformTaskRunsWhenNeverRunBefore(t *testing.T) {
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

func TestPerformTaskSkipsWhenLockCannotBeObtained(t *testing.T) {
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
		t.Fatal("runner terminated before the context was cancelled")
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
