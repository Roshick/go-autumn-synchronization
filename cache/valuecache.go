package cache

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// minSweepWrites is the minimum number of writes between two sweeps that
// remove expired entries which are never looked up again.
const minSweepWrites = 64

// valueCache is the shared storage core of the in-process caches: a concurrent
// map with lazy entry expiry and write-amortized sweeps, plus the singleflight
// group used by GetOrSet. The value type is a storage detail: the copying
// memory cache stores JSON strings plus raw byte slices, the native cache
// stores the values themselves.
//
// The zero value is ready to use.
type valueCache[Stored any] struct {
	store sync.Map
	group singleflight.Group

	// hasExpiring enables sweeps once any entry was written with retention.
	hasExpiring atomic.Bool
	// writesSinceSweep and sweepThreshold amortize sweeps: a sweep runs once
	// the number of writes reaches the number of entries left by the last one.
	writesSinceSweep atomic.Int64
	sweepThreshold   atomic.Int64
	sweeping         atomic.Bool
}

// storedEntry is one cached value with its optional expiry.
type storedEntry[Stored any] struct {
	value Stored
	// expiresAt is zero for entries without retention.
	expiresAt time.Time
}

func (e *storedEntry[Stored]) expired(now time.Time) bool {
	return !e.expiresAt.IsZero() && !now.Before(e.expiresAt)
}

// put stores value under key, applying the retention as an expiry and
// triggering an amortized sweep when entries carry retention.
func (c *valueCache[Stored]) put(key string, value Stored, retention time.Duration) {
	entry := &storedEntry[Stored]{value: value}
	if retention > 0 {
		entry.expiresAt = time.Now().Add(retention)
		c.hasExpiring.Store(true)
	}
	c.store.Store(key, entry)
	c.maybeSweep()
}

// load returns the live entry for key and removes it if it has expired.
func (c *valueCache[Stored]) load(key string, now time.Time) (*storedEntry[Stored], bool) {
	value, ok := c.store.Load(key)
	if !ok {
		return nil, false
	}
	entry, ok := value.(*storedEntry[Stored])
	if !ok {
		return nil, false
	}
	if entry.expired(now) {
		// Only delete this exact entry; a concurrent Set may have replaced it.
		c.store.CompareAndDelete(key, entry)
		return nil, false
	}
	return entry, true
}

// rangeLive calls fn for every live entry and removes expired entries.
func (c *valueCache[Stored]) rangeLive(fn func(key string, entry *storedEntry[Stored]) bool) {
	now := time.Now()
	c.store.Range(func(key, value any) bool {
		entry, ok := value.(*storedEntry[Stored])
		if !ok {
			return true
		}
		if entry.expired(now) {
			c.store.CompareAndDelete(key, entry)
			return true
		}
		name, ok := key.(string)
		if !ok {
			return true
		}
		return fn(name, entry)
	})
}

// maybeSweep removes expired entries that are not looked up again. Sweeps run
// on the writing goroutine and their cost is amortized over the writes since
// the previous sweep, so expired entries can at most double the live entries
// (plus minSweepWrites) between sweeps.
func (c *valueCache[Stored]) maybeSweep() {
	if !c.hasExpiring.Load() {
		return
	}
	writes := c.writesSinceSweep.Add(1)
	if writes < max(minSweepWrites, c.sweepThreshold.Load()) {
		return
	}
	if !c.sweeping.CompareAndSwap(false, true) {
		return
	}
	defer c.sweeping.Store(false)

	c.writesSinceSweep.Store(0)
	var remaining int64
	c.rangeLive(func(string, *storedEntry[Stored]) bool {
		remaining++
		return true
	})
	c.sweepThreshold.Store(remaining)
}

// remainingRetention returns how long the live entry for key stays cached.
func (c *valueCache[Stored]) remainingRetention(key string, now time.Time) (time.Duration, bool) {
	entry, ok := c.load(key, now)
	if !ok {
		return 0, false
	}
	if entry.expiresAt.IsZero() {
		return math.MaxInt64, true
	}
	return entry.expiresAt.Sub(now), true
}
