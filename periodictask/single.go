package periodictask

import (
	"context"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"

	"github.com/Roshick/go-autumn-synchronization/locker"
)

type PeriodicSingleTaskRunner struct {
	taskKey     string
	taskFunc    func(context.Context) error
	coordinator Coordinator
	config      Config

	mu sync.Mutex
	// nextAttempt is the earliest time a retry may run while FailureBackoff
	// is configured; the zero value means "not backing off". Guarded by mu.
	nextAttempt time.Time
	done        atomic.Value
}

type Config struct {
	TaskInterval    time.Duration
	TaskTimeout     time.Duration
	RunnerFrequency time.Duration
	// FailureBackoff delays the next attempt after a failed run. Zero keeps
	// the historical behavior of retrying on every tick.
	FailureBackoff time.Duration
}

func NewSingleTaskRunner(
	ctx context.Context,
	taskKey string,
	taskFunc func(context.Context) error,
	coordinator Coordinator,
	config *Config,
) *PeriodicSingleTaskRunner {
	var vConfig Config
	if config != nil {
		vConfig = *config
	}
	defaults := CreateDefaultConfig()
	if vConfig.TaskInterval <= 0 {
		vConfig.TaskInterval = defaults.TaskInterval
	}
	if vConfig.TaskTimeout <= 0 {
		vConfig.TaskTimeout = defaults.TaskTimeout
	}
	if vConfig.RunnerFrequency <= 0 {
		vConfig.RunnerFrequency = defaults.RunnerFrequency
	}
	if vConfig.FailureBackoff < 0 {
		vConfig.FailureBackoff = 0
	}

	runner := &PeriodicSingleTaskRunner{
		taskKey:     taskKey,
		taskFunc:    taskFunc,
		coordinator: coordinator,
		config:      vConfig,
	}

	go runner.start(ctx)
	return runner
}

const (
	defaultTaskInterval    = 60
	defaultTaskTimeout     = 10
	defaultRunnerFrequency = 10
)

func CreateDefaultConfig() Config {
	return Config{
		TaskInterval:    defaultTaskInterval * time.Minute,
		TaskTimeout:     defaultTaskTimeout * time.Minute,
		RunnerFrequency: defaultRunnerFrequency * time.Second,
	}
}

// Done copied from [context.Context].
func (r *PeriodicSingleTaskRunner) Done() <-chan struct{} {
	d, ok := r.done.Load().(chan struct{})
	if ok {
		return d
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok = r.done.Load().(chan struct{})
	if !ok {
		d = make(chan struct{})
		r.done.Store(d)
	}
	return d
}

func (r *PeriodicSingleTaskRunner) start(ctx context.Context) {
	defer r.terminate()
	defer func() {
		if v := recover(); v != nil {
			aulogging.Logger.Ctx(ctx).Error().
				With(StackTraceLogField, string(debug.Stack())).
				Printf("periodic-task runner '%s' exited due to panic: %v", r.taskKey, v)
		}
	}()
	r.performTask(ctx)
	timer := time.NewTimer(r.config.RunnerFrequency)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			r.performTask(ctx)
			timer.Reset(r.config.RunnerFrequency)
		}
	}
}

func (r *PeriodicSingleTaskRunner) performTask(
	ctx context.Context,
) {
	if r.backoffPending() {
		return
	}

	callback := func(ctx context.Context) error {
		rTime, err := r.coordinator.LastRunTimestamp(ctx, r.taskKey)
		if err != nil {
			return err
		}
		if rTime != nil && time.Since(*rTime) < r.config.TaskInterval {
			return nil
		}

		aulogging.Logger.Ctx(ctx).
			Info().
			Printf("periodic-task '%s' last-run time threshold exceeded, executing task", r.taskKey)
		if err = r.invokeTask(ctx); err != nil {
			return err
		}

		if err = r.coordinator.UpdateLastRunTimestamp(ctx, r.taskKey); err != nil {
			return err
		}
		return nil
	}

	tCtx, cancel := context.WithTimeout(ctx, r.config.TaskTimeout)
	defer cancel()
	lCtx, release, acquired, err := r.acquireLock(tCtx)
	if !acquired {
		if err != nil {
			aulogging.Logger.Ctx(tCtx).Warn().WithErr(err).
				Printf("failed to obtain lock for periodic-task '%s'", r.taskKey)
		} else {
			aulogging.Logger.Ctx(tCtx).
				Debug().
				Printf("periodic-task '%s' is locked elsewhere, skipping tick", r.taskKey)
		}
		return
	}
	defer release()

	if err = callback(lCtx); err != nil {
		aulogging.Logger.Ctx(lCtx).Warn().WithErr(err).Printf("failed to perform periodic-task '%s'", r.taskKey)
		r.markFailure()
		return
	}
	r.clearFailure()
}

// invokeTask runs the task function and converts a panic into an error so
// that one panicking attempt cannot terminate the runner loop.
func (r *PeriodicSingleTaskRunner) invokeTask(
	ctx context.Context,
) (err error) {
	defer func() {
		if v := recover(); v != nil {
			aulogging.Logger.Ctx(ctx).Error().
				With(StackTraceLogField, string(debug.Stack())).
				Printf("periodic-task '%s' panicked: %v", r.taskKey, v)
			err = fmt.Errorf("periodic-task '%s' panicked: %v", r.taskKey, v)
		}
	}()
	return r.taskFunc(ctx)
}

// acquireLock obtains the task lock, using non-blocking acquisition when the
// coordinator supports it. The bool result is false when the lock is held by
// others; this is signalled without an error.
func (r *PeriodicSingleTaskRunner) acquireLock(
	ctx context.Context,
) (context.Context, context.CancelFunc, bool, error) {
	if tryLocker, ok := r.coordinator.(locker.TryLocker); ok {
		return tryLocker.TryObtainLock(ctx, r.taskKey)
	}
	lCtx, cancel, err := r.coordinator.ObtainLock(ctx, r.taskKey)
	if err != nil {
		return nil, nil, false, err
	}
	return lCtx, cancel, true, nil
}

// backoffPending reports whether a previous failure requires waiting before
// the next attempt. Without a configured FailureBackoff, every tick retries.
func (r *PeriodicSingleTaskRunner) backoffPending() bool {
	if r.config.FailureBackoff <= 0 {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return time.Now().Before(r.nextAttempt)
}

func (r *PeriodicSingleTaskRunner) markFailure() {
	if r.config.FailureBackoff <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextAttempt = time.Now().Add(r.config.FailureBackoff)
}

func (r *PeriodicSingleTaskRunner) clearFailure() {
	if r.config.FailureBackoff <= 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextAttempt = time.Time{}
}

func (r *PeriodicSingleTaskRunner) terminate() {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, _ := r.done.Load().(chan struct{})
	if d == nil {
		d = make(chan struct{})
		close(d)
		r.done.Store(d)
	} else {
		close(d)
	}
}
