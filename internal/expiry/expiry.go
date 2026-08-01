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
	"math/rand"
	"time"

	"verdis-go/internal/store"
)

// Sweeper periodically scans the store for expired keys and removes
// them.
type Sweeper struct {
	store    *store.Store
	interval time.Duration
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// NewSweeper creates a Sweeper that scans every interval. A sensible
// default is 100ms — frequent enough that expired keys don't linger
// long, cheap enough not to matter on CPU.
func NewSweeper(s *store.Store, interval time.Duration) *Sweeper {
	return &Sweeper{
		store:    s,
		interval: interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
}

// Start runs the sweep loop in a new goroutine. Call Stop to shut it
// down cleanly (e.g. on server shutdown).
func (sw *Sweeper) Start() {
	go sw.loop()
}

func (sw *Sweeper) loop() {
	defer close(sw.doneCh)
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
//
// Real Redis doesn't do a full scan every cycle either — it uses a
// randomized sampling approach (test 20 random keys with a TTL, if more
// than 25% were expired repeat) to bound the cost on huge keyspaces.
// This implementation does a full shard scan each tick instead, which is
// simpler and correct, and is an acceptable tradeoff at the scale a
// single-instance learning project runs at. Worth naming as a known
// simplification vs. production Redis's sampling strategy.
func (sw *Sweeper) sweepOnce() {
	sw.store.ForEachShard(func(data map[string]*store.Entry, now time.Time) {
		for key, entry := range data {
			if !entry.ExpiresAt.IsZero() && now.After(entry.ExpiresAt) {
				delete(data, key)
			}
		}
	})
}

// randomJitter is available for callers who want to stagger sweeper
// start times across multiple Sweeper instances (not needed for a
// single-process server, but kept small and here in case replication
// introduces multiple stores in one process during testing).
func randomJitter(base time.Duration) time.Duration {
	jitter := time.Duration(rand.Int63n(int64(base) / 10))
	return base + jitter
}
