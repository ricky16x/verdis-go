// Package persistence implements two durability mechanisms, mirroring
// real Redis:
//
//	AOF (Append-Only File): every write command is logged to disk as it
//	happens, in RESP wire format. On restart, replaying the log from
//	the top reconstructs the exact state. Strong durability, but the
//	log grows forever and replay gets slower as it grows (until
//	compaction/rewrite, not implemented here — see file comment).
//
//	RDB (point-in-time snapshot): a full dump of the keyspace at some
//	moment, loaded much faster than an AOF replay since it's just
//	"read the data back," no command re-execution. Weaker durability
//	(anything written since the last snapshot is lost on crash), but
//	this is also what full sync to a new replica is built on
//	(internal/replication) — sending a fresh replica the whole dataset
//	is exactly the RDB use case.
//
// A production setup typically uses both: RDB snapshots for fast
// restarts/replica bootstrapping, AOF for minimal data loss on crash.
package persistence

import (
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// AOF appends every write command to a log file in RESP format — the
// exact same wire format clients use, which means the log is trivially
// replayable through the same resp.Reader + command.Dispatcher used for
// live traffic. No separate serialization format needed.
type AOF struct {
	mu     sync.Mutex
	path   string
	file   *os.File
	writer *resp.Writer

	syncPolicy SyncPolicy
	stopCh     chan struct{}
	doneCh     chan struct{}
}

// SyncPolicy controls how aggressively the AOF is flushed to physical
// disk (fsync), trading durability against write throughput — same
// three-way tradeoff real Redis's appendfsync setting exposes.
type SyncPolicy int

const (
	// SyncAlways fsyncs after every single write. Strongest durability
	// (a crash loses nothing), but a disk round-trip on every write
	// command tanks throughput.
	SyncAlways SyncPolicy = iota
	// SyncEverySecond fsyncs on a 1-second background timer. Real
	// Redis's default — bounds potential data loss to ~1 second of
	// writes while keeping per-command latency low, since individual
	// writes only hit the OS page cache, not physical disk.
	SyncEverySecond
	// SyncNever leaves fsync entirely to the OS's own flush schedule.
	// Fastest, weakest durability guarantee.
	SyncNever
)

// OpenAOF opens (or creates) the AOF file at path in append mode.
func OpenAOF(path string, policy SyncPolicy) (*AOF, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("persistence: opening AOF file: %w", err)
	}
	a := &AOF{
		path:       path,
		file:       f,
		writer:     resp.NewWriter(f),
		syncPolicy: policy,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	if policy == SyncEverySecond {
		go a.syncLoop()
	} else {
		close(a.doneCh) // no background loop running, nothing to wait for on Close
	}
	return a, nil
}

// Append logs one write command (already known to have succeeded — the
// command layer only calls this via Propagate for successful writes) to
// the AOF, encoded the same way a client would have sent it.
func (a *AOF) Append(cmdName string, args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	elems := make([]resp.Value, 0, len(args)+1)
	elems = append(elems, resp.BulkStringValue(cmdName))
	for _, arg := range args {
		elems = append(elems, resp.BulkStringValue(arg))
	}
	if err := a.writer.Write(resp.ArrayValue(elems)); err != nil {
		return fmt.Errorf("persistence: appending to AOF: %w", err)
	}
	if a.syncPolicy == SyncAlways {
		return a.file.Sync()
	}
	return nil
}

func (a *AOF) syncLoop() {
	defer close(a.doneCh)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			a.mu.Lock()
			a.file.Sync()
			a.mu.Unlock()
		case <-a.stopCh:
			return
		}
	}
}

// Close stops any background sync loop, fsyncs, and closes the file.
func (a *AOF) Close() error {
	if a.syncPolicy == SyncEverySecond {
		close(a.stopCh)
		<-a.doneCh
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	_ = a.file.Sync()
	return a.file.Close()
}

// RewriteFromStore atomically replaces the AOF file with a compacted
// snapshot of s (used when a replica completes a FULLRESYNC).
func (a *AOF) RewriteFromStore(s *store.Store) error {
	dir := filepath.Dir(a.path)
	tmp, err := os.CreateTemp(dir, filepath.Base(a.path)+".rewrite-*")
	if err != nil {
		return fmt.Errorf("persistence: creating AOF rewrite temp file: %w", err)
	}
	tmpPath := tmp.Name()
	_ = tmp.Close()

	if err := SaveRDB(tmpPath, s); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if err := os.Rename(tmpPath, a.path); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("persistence: replacing AOF: %w", err)
	}
	f, err := os.OpenFile(a.path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("persistence: reopening AOF after rewrite: %w", err)
	}
	_ = a.file.Close()
	a.file = f
	a.writer = resp.NewWriter(f)
	return nil
}

// ReplayAOF reads every command logged at path and re-applies it via
// disp against ctx, reconstructing store state from scratch. Called
// once at startup, before the server starts accepting client
// connections. ctx.Propagate must be nil during replay — otherwise
// replay would re-append every command it's replaying right back into
// the AOF, corrupting it.
func ReplayAOF(path string, disp *command.Dispatcher, ctx *command.Context) (commandsApplied int, err error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil // no AOF yet — fresh start, nothing to replay
		}
		return 0, fmt.Errorf("persistence: opening AOF for replay: %w", err)
	}
	defer f.Close()

	if ctx.Propagate != nil {
		return 0, fmt.Errorf("persistence: refusing AOF replay with non-nil Propagate (would corrupt the log)")
	}

	reader := resp.NewReader(f)
	var validOffset int64
	for {
		val, rerr := reader.Read()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			// A crash mid-write leaves a torn tail at the end of the AOF.
			// Truncate back to the last complete command and continue,
			// matching real Redis's default aof-load-truncated behavior.
			log.Printf("persistence: truncating torn AOF tail at offset %d: %v", validOffset, rerr)
			f.Close()
			if terr := os.Truncate(path, validOffset); terr != nil {
				return commandsApplied, fmt.Errorf("persistence: truncating torn AOF at %d: %w", validOffset, terr)
			}
			return commandsApplied, nil
		}
		argv, serr := val.AsStrings()
		if serr != nil {
			log.Printf("persistence: truncating malformed AOF tail at offset %d: %v", validOffset, serr)
			f.Close()
			if terr := os.Truncate(path, validOffset); terr != nil {
				return commandsApplied, fmt.Errorf("persistence: truncating malformed AOF at %d: %w", validOffset, terr)
			}
			return commandsApplied, nil
		}
		reply := disp.Dispatch(ctx, argv)
		if reply.Type == resp.Error {
			// A command that succeeded when originally logged shouldn't
			// fail on replay against a freshly rebuilt store — if it
			// does, the AOF or the store logic has a bug worth
			// surfacing loudly rather than silently ignoring.
			return commandsApplied, fmt.Errorf("persistence: AOF replay command %d (%v) failed: %s", commandsApplied, argv, reply.Str)
		}
		validOffset = reader.BytesRead()
		commandsApplied++
	}
	return commandsApplied, nil
}
