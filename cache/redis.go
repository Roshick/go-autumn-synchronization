package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	aulogging "github.com/StephanHCB/go-autumn-logging"
	"github.com/redis/rueidis"
	"golang.org/x/sync/singleflight"
)

// scanBatchSize and mgetBatchSize bound how many keys a single SCAN or MGET
// round-trip handles, keeping commands small when a cache holds many entries.
const (
	scanBatchSize = 100
	mgetBatchSize = 100
)

type redisCache[Entity any] struct {
	client rueidis.Client
	key    string
	group  singleflight.Group

	// ownsClient is true when this cache created the client itself and
	// therefore closes it in Close.
	ownsClient bool
	// closed makes Close idempotent.
	closed atomic.Bool
}

func NewRedisCache[Entity any](
	redisURL string,
	redisPassword string,
	key string,
) (Cache[Entity], error) {
	client, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{redisURL},
		Password:    redisPassword,
	})
	if err != nil {
		return nil, err
	}

	return &redisCache[Entity]{
		client:     client,
		key:        key,
		ownsClient: true,
	}, nil
}

// NewRedisCacheWithClient returns a cache that uses the given rueidis client,
// which lets callers configure options (TLS, database selection, Sentinel or
// Cluster addresses, timeouts) and share one client across instances. The
// caller keeps ownership of the client: Close on the returned cache does not
// close it. Since the constructor returns the Cache interface, close it via
// the optional pattern: if closer, ok := c.(interface{ Close() }); ok {
// closer.Close() }.
func NewRedisCacheWithClient[Entity any](
	client rueidis.Client,
	key string,
) Cache[Entity] {
	return &redisCache[Entity]{
		client: client,
		key:    key,
	}
}

// Close closes the underlying rueidis client if this cache owns it. Caches
// built by NewRedisCacheWithClient leave the caller-owned client open.
// Repeated calls are safe.
func (c *redisCache[Entity]) Close() {
	if !c.ownsClient {
		return
	}
	if c.closed.CompareAndSwap(false, true) {
		c.client.Close()
	}
}

func (c *redisCache[Entity]) GetOrSet(
	ctx context.Context,
	key string,
	loader func(context.Context) (Entity, error),
	retention time.Duration,
) (*Entity, error) {
	return getOrSet(ctx, c, &c.group, key, loader, retention)
}

func (c *redisCache[Entity]) Entries(
	ctx context.Context,
) (map[string]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all entries from cache '%s'", c.key)
	keys, err := c.Keys(ctx)
	if err != nil {
		return nil, err
	}
	entries := make(map[string]Entity, len(keys))
	for start := 0; start < len(keys); start += mgetBatchSize {
		end := min(start+mgetBatchSize, len(keys))
		batch := keys[start:end]
		fullKeys := make([]string, 0, len(batch))
		for _, key := range batch {
			fullKeys = append(fullKeys, c.entryKey(key))
		}
		values, mgetErr := c.client.Do(ctx, c.client.B().Mget().Key(fullKeys...).Build()).AsStrSlice()
		if mgetErr != nil {
			return nil, mgetErr
		}
		for i, jsonValue := range values {
			if jsonValue == "" {
				// entry expired or was removed between the SCAN and this MGET
				continue
			}
			var value Entity
			if unmarshalErr := json.Unmarshal([]byte(jsonValue), &value); unmarshalErr != nil {
				return nil, unmarshalErr
			}
			entries[batch[i]] = value
		}
	}
	return entries, nil
}

func (c *redisCache[Entity]) Keys(
	ctx context.Context,
) ([]string, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all keys from cache '%s'", c.key)
	prefix := c.entryKeyPrefix()
	pattern := c.entryKeyPattern()

	keys := make([]string, 0)
	var cursor uint64
	for {
		cmd := c.client.B().Scan().Cursor(cursor).Match(pattern).Count(scanBatchSize).Build()
		result := c.client.Do(ctx, cmd)
		if err := result.Error(); err != nil {
			return nil, err
		}
		scanEntry, err := result.AsScanEntry()
		if err != nil {
			return nil, err
		}
		for _, keyWithPrefix := range scanEntry.Elements {
			keys = append(keys, strings.TrimPrefix(keyWithPrefix, prefix))
		}
		cursor = scanEntry.Cursor
		if cursor == 0 {
			return keys, nil
		}
	}
}

func (c *redisCache[Entity]) Values(
	ctx context.Context,
) ([]Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching all values from cache '%s'", c.key)
	entries, err := c.Entries(ctx)
	if err != nil {
		return nil, err
	}
	values := make([]Entity, 0)
	for _, value := range entries {
		values = append(values, value)
	}
	return values, nil
}

func (c *redisCache[Entity]) Set(
	ctx context.Context,
	key string,
	value Entity,
	retention time.Duration,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("setting value of '%s' in cache '%s'", key, c.key)
	jsonBytes, err := json.Marshal(value)
	if err != nil {
		return err
	}

	cmd := c.client.B().Set().Key(c.entryKey(key)).Value(string(jsonBytes))
	if retention > 0 {
		retentionDuration := retention / time.Millisecond
		if retention%time.Millisecond != 0 {
			retentionDuration++
		}
		cmd.PxMilliseconds(int64(retentionDuration))
	}

	return c.client.Do(ctx, cmd.Build()).Error()
}

func (c *redisCache[Entity]) Get(
	ctx context.Context,
	key string,
) (*Entity, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching value of '%s' from cache '%s'", key, c.key)
	result := c.client.Do(ctx, c.client.B().Get().Key(c.entryKey(key)).Build())
	if err := result.Error(); err != nil {
		if rueidis.IsRedisNil(err) {
			//nolint:nilnil // a cache miss is signalled by a nil value without an error
			return nil, nil
		}
		return nil, err
	}

	jsonString, toStringErr := result.ToString()
	if toStringErr != nil {
		return nil, toStringErr
	}

	var value Entity
	if err := json.Unmarshal([]byte(jsonString), &value); err != nil {
		return nil, err
	}
	return &value, nil
}

func (c *redisCache[Entity]) Remove(
	ctx context.Context,
	key string,
) error {
	aulogging.Logger.Ctx(ctx).Debug().Printf("removing value of '%s' from cache '%s'", key, c.key)
	return c.client.Do(ctx, c.client.B().Del().Key(c.entryKey(key)).Build()).Error()
}

func (c *redisCache[Entity]) RemainingRetention(
	ctx context.Context,
	key string,
) (time.Duration, error) {
	aulogging.Logger.Ctx(ctx).Debug().Printf("fetching remaining retention of '%s' cache '%s'", key, c.key)
	result := c.client.Do(ctx, c.client.B().Pttl().Key(c.entryKey(key)).Build())
	if err := result.Error(); err != nil {
		return 0, err
	}

	ttlInMillis, err := result.AsInt64()
	if err != nil {
		return 0, err
	}
	return time.Millisecond * time.Duration(ttlInMillis), nil
}

func (c *redisCache[Entity]) entryKeyPrefix() string {
	return fmt.Sprintf("%s|", c.key)
}

// entryKeyPattern builds the SCAN MATCH pattern for this cache's entries.
// The prefix is glob-escaped so a cache name containing wildcard characters
// cannot pick up keys of other caches.
func (c *redisCache[Entity]) entryKeyPattern() string {
	escaped := strings.NewReplacer(
		`\`, `\\`,
		`*`, `\*`,
		`?`, `\?`,
		`[`, `\[`,
		`]`, `\]`,
	).Replace(c.entryKeyPrefix())
	return escaped + "*"
}

func (c *redisCache[Entity]) entryKey(key string) string {
	return fmt.Sprintf("%s%s", c.entryKeyPrefix(), key)
}
