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
	guard    func(fn func())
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

// SetGuard makes removals run inside guard. A master passes the
// dispatcher's write lock, so that removing a key and propagating its DEL
// can't interleave with a client write to that same key.
func (sw *Sweeper) SetGuard(guard func(fn func())) {
	sw.guard = guard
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

// sweepOnce deletes every key whose TTL has elapsed. The scan only takes
// read locks; the guard is held just for the removals.
func (sw *Sweeper) sweepOnce() {
	expired := sw.store.ExpiredKeys()
	if len(expired) == 0 {
		return
	}
	remove := func() {
		for _, key := range expired {
			sw.store.RemoveIfExpired(key)
		}
	}
	if sw.guard != nil {
		sw.guard(remove)
	} else {
		remove()
	}
}
