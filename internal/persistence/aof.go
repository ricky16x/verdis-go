// Package persistence implements two durability mechanisms, mirroring
// real Redis:
//
//	AOF (Append-Only File): every write command is logged to disk as it
//	happens, in RESP wire format. On restart, replaying the log from
//	the top reconstructs the exact state. Strong durability, but the
//	log grows with every write, so it is periodically replaced by a
//	compact equivalent (see rewrite.go).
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
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/resp"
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
	size   int64 // bytes in file
	lost   bool  // an append or sync failed since the last rewrite started
	gap    bool  // lost data hasn't been restored by a completed rewrite yet

	// Group commit, for SyncAlways. Positions count bytes ever appended, so
	// unlike size they never go back. syncMu is held while syncing and is
	// taken before mu.
	appended int64 // guarded by mu
	syncMu   sync.Mutex
	synced   int64 // guarded by syncMu
	fsync    func(*os.File) error

	syncPolicy SyncPolicy
	stopCh     chan struct{}
	wg         sync.WaitGroup // background loops

	rewriter // see rewrite.go
}

// aofFile is the io.Writer behind AOF.writer. It tracks the file's size.
type aofFile struct{ a *AOF }

func (w aofFile) Write(p []byte) (int, error) {
	n, err := w.a.file.Write(p)
	w.a.size += int64(n)
	return n, err
}

// setFile makes f, holding size bytes, the live log. Callers must hold a.mu
// (or own a exclusively).
func (a *AOF) setFile(f *os.File, size int64) {
	a.file = f
	a.size = size
	a.writer = resp.NewWriter(aofFile{a})
}

// SyncPolicy controls how aggressively the AOF is flushed to physical
// disk (fsync), trading durability against write throughput — same
// three-way tradeoff real Redis's appendfsync setting exposes.
type SyncPolicy int

const (
	// SyncAlways fsyncs before a write is acknowledged (see Commit).
	// Strongest durability: a crash loses nothing a client was told had
	// succeeded. Each write waits for the disk, but concurrent writes share
	// one fsync.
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
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("persistence: reading AOF size: %w", err)
	}
	a := &AOF{
		path:       path,
		syncPolicy: policy,
		stopCh:     make(chan struct{}),
		fsync:      (*os.File).Sync,
	}
	a.setFile(f, info.Size())
	if policy != SyncNever {
		a.wg.Add(1)
		go a.syncLoop()
	}
	return a, nil
}

// Append logs one write command (already known to have succeeded — the
// command layer only calls this via Propagate for successful writes) to
// the AOF, encoded the same way a client would have sent it. It doesn't wait
// for the disk; under SyncAlways, call Commit before acknowledging the write.
func (a *AOF) Append(cmdName string, args []string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	elems := make([]resp.Value, 0, len(args)+1)
	elems = append(elems, resp.BulkStringValue(cmdName))
	for _, arg := range args {
		elems = append(elems, resp.BulkStringValue(arg))
	}
	before := a.size
	if err := a.writer.Write(resp.ArrayValue(elems)); err != nil {
		// Typically a full disk. Cut off the partial command so that later
		// appends still produce a readable log, and note the gap: the next
		// rewrite repairs it from memory.
		_ = a.file.Truncate(before)
		a.setFile(a.file, before)
		a.lost, a.gap = true, true
		return fmt.Errorf("persistence: appending to AOF: %w", err)
	}
	a.appended += a.size - before
	return nil
}

// Commit blocks until every command appended so far is on disk, if the policy
// is SyncAlways; otherwise it returns at once. Callers that arrive while an
// fsync is running wait for it, and then a single further fsync covers all of
// them. If it fails, the write must not be acknowledged.
func (a *AOF) Commit() error {
	if a.syncPolicy != SyncAlways {
		return nil
	}
	a.mu.Lock()
	target := a.appended
	a.mu.Unlock()

	a.syncMu.Lock()
	defer a.syncMu.Unlock()
	a.mu.Lock()
	f, upTo, gap := a.file, a.appended, a.gap
	a.mu.Unlock()
	if gap {
		return errors.New("persistence: the AOF is missing writes after an earlier failure")
	}
	if a.synced >= target {
		return nil
	}
	if err := a.fsync(f); err != nil {
		// The kernel may have dropped the data, so a retry that succeeds
		// proves nothing. Have the log rewritten from memory instead.
		a.mu.Lock()
		a.lost, a.gap = true, true
		a.mu.Unlock()
		return fmt.Errorf("persistence: syncing AOF: %w", err)
	}
	a.synced = upTo
	return nil
}

func (a *AOF) syncLoop() {
	defer a.wg.Done()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if a.syncPolicy == SyncAlways {
				// Writes no client waits for: expirations, or everything
				// when this is a replica.
				if err := a.Commit(); err != nil {
					log.Print(err)
				}
				continue
			}
			// Sync without the lock, or every write would stall behind the
			// disk. If a rewrite swaps and closes the file meanwhile, the
			// error is harmless: the replacement is synced next time.
			a.mu.Lock()
			f := a.file
			a.mu.Unlock()
			_ = f.Sync()
		case <-a.stopCh:
			return
		}
	}
}

// Close stops the background loops (waiting for a running rewrite), fsyncs,
// and closes the file.
func (a *AOF) Close() error {
	close(a.stopCh)
	a.wg.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	_ = a.file.Sync()
	return a.file.Close()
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

	// Commands must be applied as they originally were, even if TTLs set
	// earlier in the file have elapsed since.
	defer ctx.Store.SetPassiveExpiry(ctx.Store.SetPassiveExpiry(true))
	defer func(prev bool) { ctx.Replaying = prev }(ctx.Replaying)
	ctx.Replaying = true

	reader := resp.NewReader(f)
	var validOffset int64
	for {
		val, rerr := reader.Read()
		if rerr == io.EOF {
			break
		}
		if rerr != nil && !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
			// Corruption in the middle of the log, not a torn tail. Refuse to
			// start instead of throwing away every command after it.
			return commandsApplied, fmt.Errorf("persistence: AOF corrupt after offset %d: %w", validOffset, rerr)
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
			return commandsApplied, fmt.Errorf("persistence: malformed AOF command at offset %d: %w", validOffset, serr)
		}
		if len(argv) == 1 && argv[0] == resetCommand {
			ctx.Store.Flush()
			validOffset = reader.BytesRead()
			continue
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
