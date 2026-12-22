package locker

import (
	"context"

	"github.com/redis/rueidis"
	"github.com/redis/rueidis/rueidislock"
)

const redisLockKeyMajority = 2

type redisLocker struct {
	locker rueidislock.Locker
}

func NewRedisLocker(
	redisURL string,
	redisPassword string,
) (Locker, error) {
	locker, err := rueidislock.NewLocker(rueidislock.LockerOption{
		ClientOption: rueidis.ClientOption{
			InitAddress: []string{redisURL},
			Password:    redisPassword},
		KeyMajority: redisLockKeyMajority,
	})

	if err != nil {
		return nil, err
	}

	return &redisLocker{
		locker: locker,
	}, nil
}

func (l *redisLocker) ObtainLock(
	ctx context.Context,
	key string,
) (context.Context, context.CancelFunc, error) {
	return l.locker.WithContext(ctx, key)
}
