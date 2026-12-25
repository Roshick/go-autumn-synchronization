//nolint:testpackage // the tests exercise unexported internals of the periodictask package
package periodictask

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Roshick/go-autumn-synchronization/cache"
	"github.com/Roshick/go-autumn-synchronization/locker"
)

func newTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

func TestRunnerNormalizesNonPositiveConfig(t *testing.T) {
	t.Parallel()
	ctx := newTestContext(t)
	defaults := CreateDefaultConfig()

	runner := NewSingleTaskRunner(
		ctx,
		"task",
		func(context.Context) error { return nil },
		newFakeCoordinator(),
		&Config{
			TaskInterval:    -time.Minute,
			TaskTimeout:     0,
			RunnerFrequency: -time.Second,
			FailureBackoff:  -time.Second,
		},
	)
	require.Equal(t, defaults.TaskInterval, runner.config.TaskInterval)
	require.Equal(t, defaults.TaskTimeout, runner.config.TaskTimeout)
	require.Equal(t, defaults.RunnerFrequency, runner.config.RunnerFrequency)
	require.Zero(t, runner.config.FailureBackoff)

	nilConfigRunner := NewSingleTaskRunner(ctx, "task",
		func(context.Context) error { return nil },
		newFakeCoordinator(),
		nil,
	)
	require.Equal(t, defaults, nilConfigRunner.config)
}

func TestRunnerSurvivesTaskPanic(t *testing.T) {
	t.Parallel()
	ctx := newTestContext(t)
	var calls atomic.Int64
	runner := NewSingleTaskRunner(ctx, "panicking",
		func(context.Context) error {
			n := calls.Add(1)
			switch n {
			case 1:
				panic("plain string panic value") // not an error: must still be logged and recovered
			case 2:
				panic(errors.New("error panic value"))
			}
			return nil
		},
		newFakeCoordinator(),
		&Config{TaskInterval: time.Millisecond, TaskTimeout: time.Second, RunnerFrequency: 5 * time.Millisecond},
	)

	require.Eventually(t, func() bool { return calls.Load() >= 3 }, 2*time.Second, 5*time.Millisecond,
		"the runner loop must continue after panicking attempts")
	select {
	case <-runner.Done():
		t.Fatal("runner terminated after a panicking task")
	default:
	}
}

func TestRunnerSkipsTickWhileLockHeld(t *testing.T) {
	t.Parallel()
	ctx := newTestContext(t)
	coordinator := NewCoordinator(locker.NewMemoryLocker(), cache.NewMemoryCache[time.Time](), 0)

	// Simulate another process holding the task lock.
	heldCtx, release, acquired, err := coordinator.(locker.TryLocker).TryObtainLock(ctx, "task")
	require.NoError(t, err)
	require.True(t, acquired)
	require.NotNil(t, heldCtx)
	defer release()

	var calls atomic.Int64
	NewSingleTaskRunner(ctx, "task",
		func(context.Context) error { calls.Add(1); return nil },
		coordinator,
		&Config{TaskInterval: time.Millisecond, TaskTimeout: time.Second, RunnerFrequency: 5 * time.Millisecond},
	)

	time.Sleep(100 * time.Millisecond)
	require.Zero(t, calls.Load(), "the task must not run while the lock is held elsewhere")

	release()
	require.Eventually(t, func() bool { return calls.Load() >= 1 }, 2*time.Second, 5*time.Millisecond,
		"the task must run again once the lock is released")
}

func TestRunnerFailureBackoffLimitsRetries(t *testing.T) {
	t.Parallel()
	ctx := newTestContext(t)
	var calls atomic.Int64
	runner := NewSingleTaskRunner(ctx, "failing",
		func(context.Context) error { calls.Add(1); return errors.New("nope") },
		newFakeCoordinator(),
		&Config{
			TaskInterval:    time.Millisecond,
			TaskTimeout:     time.Second,
			RunnerFrequency: 5 * time.Millisecond,
			FailureBackoff:  100 * time.Millisecond,
		},
	)

	time.Sleep(350 * time.Millisecond)
	n := calls.Load()
	require.Positive(t, n)
	require.Less(t, n, int64(8), "backoff must limit retries; without it ~70 calls would fit into 350ms")
	select {
	case <-runner.Done():
		t.Fatal("runner terminated after failing tasks")
	default:
	}
}

func TestRunnerRetriesEveryTickWithoutBackoff(t *testing.T) {
	t.Parallel()
	ctx := newTestContext(t)
	var calls atomic.Int64
	NewSingleTaskRunner(ctx, "failing",
		func(context.Context) error { calls.Add(1); return errors.New("nope") },
		newFakeCoordinator(),
		&Config{
			TaskInterval:    time.Millisecond,
			TaskTimeout:     time.Second,
			RunnerFrequency: 5 * time.Millisecond,
			FailureBackoff:  0, // zero keeps the historical per-tick retry behavior
		},
	)

	time.Sleep(150 * time.Millisecond)
	require.GreaterOrEqual(t, calls.Load(), int64(5), "zero backoff must retry on every tick")
}
