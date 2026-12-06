// Package expiry implements active (proactive) key expiration: a
// background sweeper that periodically scans the store for expired keys
// and deletes them, rather than relying solely on lazy expiration
// (which only catches an expired key when something happens to read it).
//
// Why both are needed: lazy-only expiration means a key that's expired
// but never read again just sits in memory forever, wasting space.
// Active-only would mean scanning the entire keyspace constantly, wasting
// CPU. Real Redis combines both for the same reason — this mirrors that.
package expiry

import (
	"time"

	"verdis-go/internal/store"
)

// Sweeper periodically scans the store for expired keys and removes
// them.
type Sweeper struct {
	store    *store.Store
	interval time.Duration
	onExpire func(key string)
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// NewSweeper creates a Sweeper that scans every interval. If interval <= 0,
// active sweeping is disabled (Stop still works cleanly).
func NewSweeper(s *store.Store, interval time.Duration) *Sweeper {
	return &Sweeper{
		store:    s,
		interval: interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
}

// SetOnExpire registers an optional callback invoked (outside store locks)
// for each key removed by the active sweeper, e.g. to propagate DEL to
// AOF and replicas.
func (sw *Sweeper) SetOnExpire(fn func(key string)) {
	sw.onExpire = fn
}

// Start runs the sweep loop in a new goroutine. Call Stop to shut it
// down cleanly (e.g. on server shutdown).
func (sw *Sweeper) Start() {
	go sw.loop()
}

func (sw *Sweeper) loop() {
	defer close(sw.doneCh)
	if sw.interval <= 0 {
		<-sw.stopCh
		return
	}
	ticker := time.NewTicker(sw.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			sw.sweepOnce()
		case <-sw.stopCh:
			return
		}
	}
}

// Stop signals the sweep loop to exit and blocks until it has.
func (sw *Sweeper) Stop() {
	close(sw.stopCh)
	<-sw.doneCh
}

// sweepOnce performs one pass over every shard, deleting any key whose
// TTL has elapsed.
func (sw *Sweeper) sweepOnce() {
	var expired []string
	sw.store.ForEachShard(func(data map[string]*store.Entry, now time.Time) {
		for key, entry := range data {
			if !entry.ExpiresAt.IsZero() && now.After(entry.ExpiresAt) {
				delete(data, key)
				if sw.onExpire != nil {
					expired = append(expired, key)
				}
			}
		}
	})
	if sw.onExpire != nil {
		for _, key := range expired {
			sw.onExpire(key)
		}
	}
}
