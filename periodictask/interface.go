package periodictask

import (
	"time"

	"context"
	"github.com/Roshick/go-autumn-synchronisation/locker"
)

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
