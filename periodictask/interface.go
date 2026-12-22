package periodictask

import (
	"time"

	"context"

	"github.com/Roshick/go-autumn-synchronization/locker"
)

// StackTraceLogField is exported so callers can log the stack trace of a
// panicking runner without hard-coding the field name.
//
//nolint:gochecknoglobals // public API constant, exposed to library consumers
var StackTraceLogField = "stack-trace"

type Coordinator interface {
	locker.Locker

	LastRunTimestamp(
		ctx context.Context,
		key string,
	) (*time.Time, error)

	UpdateLastRunTimestamp(
		ctx context.Context,
		key string,
	) error
}
