package periodictask

import (
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"context"

	aulogging "github.com/StephanHCB/go-autumn-logging"
)

type PeriodicSingleTaskRunner struct {
	taskKey     string
	taskFunc    func(context.Context) error
	coordinator Coordinator
	config      Config

	mu   sync.Mutex
	done atomic.Value
}

type Config struct {
	TaskInterval    time.Duration
	TaskTimeout     time.Duration
	RunnerFrequency time.Duration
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
	} else {
		vConfig = CreateDefaultConfig()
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
		if err, ok := recover().(error); ok {
			aulogging.Logger.Ctx(ctx).Error().
				WithErr(err).
				With(StackTraceLogField, string(debug.Stack())).
				Printf("periodic-task runner '%s' exited due to panic", r.taskKey)
		}
	}()
	r.performTask(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(r.config.RunnerFrequency):
			r.performTask(ctx)
		}
	}
}

func (r *PeriodicSingleTaskRunner) performTask(
	ctx context.Context,
) {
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
		if err = r.taskFunc(ctx); err != nil {
			return err
		}

		if err = r.coordinator.UpdateLastRunTimestamp(ctx, r.taskKey); err != nil {
			return err
		}
		return nil
	}

	tCtx, cancel := context.WithTimeout(ctx, r.config.TaskTimeout)
	defer cancel()
	lCtx, release, err := r.coordinator.ObtainLock(tCtx, r.taskKey)
	if err != nil {
		aulogging.Logger.Ctx(tCtx).Warn().WithErr(err).Printf("failed to obtain lock for periodic-task '%s'", r.taskKey)
		return
	}
	defer release()

	if err = callback(lCtx); err != nil {
		aulogging.Logger.Ctx(lCtx).Warn().WithErr(err).Printf("failed to perform periodic-task '%s'", r.taskKey)
	}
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
