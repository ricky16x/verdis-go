package persistence

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"verdis-go/internal/store"
)

// resetCommand opens a rewritten AOF. The rest of the file is the complete
// dataset, so replay must discard whatever an older RDB already loaded.
// It is only understood by ReplayAOF, not exposed to clients.
const resetCommand = "FLUSHALL"

// rewriteRetryDelay is how long automatic rewriting pauses after a failure
// (e.g. a full disk) before trying again.
const rewriteRetryDelay = time.Minute

// rewriter is the part of AOF that replaces the log with a compact one.
type rewriter struct {
	rewriteMu sync.Mutex    // held for the duration of one rewrite
	requests  chan struct{} // manual requests; nil until StartRewriter
	running   atomic.Bool
	baseSize  int64 // log size right after the last rewrite; guarded by AOF.mu
}

// ErrRewriteInProgress is returned by RequestRewrite if one is already
// running or about to.
var ErrRewriteInProgress = errors.New("Background append only file rewriting already in progress")

// RewriteFromStore replaces the AOF with a compact snapshot of s. No writes
// may be applied to s while it runs.
func (a *AOF) RewriteFromStore(s *store.Store) error {
	return a.Rewrite(s, func(fn func()) { fn() })
}

// Rewrite atomically replaces the AOF with the shortest log that rebuilds
// the same data: a snapshot of s, followed by the commands logged since that
// snapshot was taken. Clients keep being served meanwhile. withWriteLock must
// run its argument while no write command is executing; it is only held for
// an instant, to fix the point in time the snapshot represents.
//
// The current log stays complete and in use until the final rename, so a
// crash or error at any point loses nothing.
func (a *AOF) Rewrite(s *store.Store, withWriteLock func(fn func())) (err error) {
	a.rewriteMu.Lock()
	defer a.rewriteMu.Unlock()

	var copied int64 // how far into the old log the new one is up to date
	var hadGap bool
	markStart := func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		copied = a.size
		hadGap = a.lost
		a.lost = false // everything up to now is in the snapshot
	}
	defer func() {
		if err != nil && hadGap {
			a.mu.Lock()
			a.lost = true
			a.mu.Unlock()
		}
	}()

	tmp, err := os.CreateTemp(filepath.Dir(a.path), filepath.Base(a.path)+".rewrite-*")
	if err != nil {
		return fmt.Errorf("persistence: creating AOF rewrite temp file: %w", err)
	}
	tmpPath := tmp.Name()
	_ = tmp.Close()
	defer func() {
		if err != nil {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := saveSnapshot(tmpPath, true, func(emit func([]store.EntrySnapshot) error) error {
		return s.StreamSnapshot(withWriteLock, markStart, emit)
	}); err != nil {
		return err
	}

	next, err := os.OpenFile(tmpPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("persistence: reopening rewritten AOF: %w", err)
	}
	defer func() {
		if err != nil {
			_ = next.Close()
		}
	}()
	old, err := os.Open(a.path)
	if err != nil {
		return fmt.Errorf("persistence: reading AOF for rewrite: %w", err)
	}
	defer old.Close()

	// Copy what was logged in the meantime. Do the bulk without blocking
	// writers, so only the last few commands are left for the locked part.
	copyUpTo := func(end int64) error {
		if _, err := io.Copy(next, io.NewSectionReader(old, copied, end-copied)); err != nil {
			return fmt.Errorf("persistence: copying recent commands to rewritten AOF: %w", err)
		}
		copied = end
		return nil
	}
	for i := 0; i < 3; i++ {
		a.mu.Lock()
		end := a.size
		a.mu.Unlock()
		if err := copyUpTo(end); err != nil {
			return err
		}
		if err := next.Sync(); err != nil {
			return fmt.Errorf("persistence: syncing rewritten AOF: %w", err)
		}
	}

	// Runs after the unlock below, as it can be slow.
	var replaced *os.File
	defer func() {
		if replaced != nil {
			syncDir(filepath.Dir(a.path))
			_ = replaced.Close()
		}
	}()
	a.syncMu.Lock() // no Commit may be using the old file while it's replaced
	defer a.syncMu.Unlock()
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lost {
		return errors.New("persistence: an AOF append failed during the rewrite")
	}
	if err := copyUpTo(a.size); err != nil {
		return err
	}
	// The last few commands are no less durable than any other recent write:
	// the sync loop gets to them within a second. Only SyncAlways promises
	// more, and it is slow anyway.
	if a.syncPolicy == SyncAlways {
		if err := next.Sync(); err != nil {
			return fmt.Errorf("persistence: syncing rewritten AOF: %w", err)
		}
	}
	info, err := next.Stat()
	if err != nil {
		return fmt.Errorf("persistence: reading rewritten AOF size: %w", err)
	}
	if err := os.Rename(tmpPath, a.path); err != nil {
		return fmt.Errorf("persistence: replacing AOF: %w", err)
	}
	if a.syncPolicy == SyncAlways {
		syncDir(filepath.Dir(a.path)) // before acknowledging anything in next
	}
	replaced = a.file
	a.setFile(next, info.Size())
	a.baseSize = info.Size()
	a.gap = false
	if a.syncPolicy == SyncAlways {
		a.synced = a.appended
	}
	return nil
}

// StartRewriter starts the background goroutine that rewrites the log, either
// on RequestRewrite or automatically: once it is at least minSize bytes and
// has grown by growthPercent since the last rewrite. growthPercent <= 0
// disables that. A log with a gap from a failed write is always rewritten.
// Close stops it.
func (a *AOF) StartRewriter(s *store.Store, withWriteLock func(fn func()), growthPercent int, minSize int64) {
	a.requests = make(chan struct{}, 1)
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		var retryAt time.Time
		for {
			select {
			case <-a.stopCh:
				return
			case <-a.requests:
			case now := <-ticker.C:
				if now.Before(retryAt) || !a.needsRewrite(growthPercent, minSize) {
					continue
				}
			}
			a.running.Store(true)
			before, start := a.Size(), time.Now()
			err := a.Rewrite(s, withWriteLock)
			a.running.Store(false)
			if err != nil {
				log.Printf("persistence: AOF rewrite failed, keeping the current log: %v", err)
				retryAt = time.Now().Add(rewriteRetryDelay)
				continue
			}
			log.Printf("persistence: AOF rewritten in %s: %d -> %d bytes", time.Since(start).Round(time.Millisecond), before, a.Size())
		}
	}()
}

func (a *AOF) needsRewrite(growthPercent int, minSize int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.lost {
		return true
	}
	if growthPercent <= 0 {
		return false
	}
	grown := float64(a.size-a.baseSize) >= float64(a.baseSize)*float64(growthPercent)/100
	return a.size >= minSize && a.size > a.baseSize && grown
}

// RequestRewrite asks the background rewriter to run now.
func (a *AOF) RequestRewrite() error {
	if a.requests == nil {
		return errors.New("AOF rewriter is not running")
	}
	if a.running.Load() {
		return ErrRewriteInProgress
	}
	select {
	case a.requests <- struct{}{}:
		return nil
	default:
		return ErrRewriteInProgress
	}
}

// Size returns the current size of the log in bytes.
func (a *AOF) Size() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.size
}

// RemoveTempFiles deletes unfinished AOF/RDB files that a crash left in dir.
// Call it only while holding the directory's lock.
func RemoveTempFiles(dir string) {
	for _, pattern := range []string{"*.aof.rewrite-*", "*.rdb.tmp-*"} {
		matches, _ := filepath.Glob(filepath.Join(dir, pattern))
		for _, m := range matches {
			_ = os.Remove(m)
		}
	}
}

// syncDir makes a rename in dir durable. Best effort: not every platform
// supports it.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}
