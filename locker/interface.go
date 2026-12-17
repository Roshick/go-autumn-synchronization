package locker

import (
	"context"
)

type Locker interface {
	ObtainLock(
		ctx context.Context,
		key string,
	) (context.Context, context.CancelFunc, error)
}
