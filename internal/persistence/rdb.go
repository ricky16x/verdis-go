package persistence

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"verdis-go/internal/command"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// SaveRDB writes a point-in-time snapshot of s to path atomically via a
// unique temp file + rename.
func SaveRDB(path string, s *store.Store) error {
	return SaveSnapshotRDB(path, s.Snapshot())
}

// SaveSnapshotRDB writes a pre-captured Snapshot to path atomically via
// a unique temp file + rename.
func SaveSnapshotRDB(path string, entries []store.EntrySnapshot) error {
	return saveSnapshot(path, entries, false)
}

// maxArgsPerCommand splits large collections over several commands, keeping
// each one well below the RESP reader's array length limit. Even, so hash
// field/value pairs stay together.
const maxArgsPerCommand = 1024

func writeCollection(w *resp.Writer, name, key string, items []string) error {
	for len(items) > 0 {
		n := min(len(items), maxArgsPerCommand)
		if err := writeCommand(w, name, append([]string{key}, items[:n]...)...); err != nil {
			return err
		}
		items = items[n:]
	}
	return nil
}

func saveSnapshot(path string, entries []store.EntrySnapshot, withReset bool) error {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	f, err := os.CreateTemp(dir, base+".tmp-*")
	if err != nil {
		return fmt.Errorf("persistence: creating RDB temp file: %w", err)
	}
	tmpPath := f.Name()

	w := resp.NewWriter(f)
	if withReset {
		if err := writeCommand(w, resetCommand); err != nil {
			f.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("persistence: writing reset marker: %w", err)
		}
	}

	// Keys that expired since the snapshot was captured are still written:
	// a later command in the AOF/replication stream may have extended them.
	for _, snap := range entries {
		var writeErr error
		switch snap.Type {
		case store.TypeString:
			writeErr = writeCommand(w, "SET", snap.Key, snap.StrVal)
		case store.TypeList:
			writeErr = writeCollection(w, "RPUSH", snap.Key, snap.ListVal)
		case store.TypeHash:
			pairs := make([]string, 0, len(snap.HashVal)*2)
			for fk, fv := range snap.HashVal {
				pairs = append(pairs, fk, fv)
			}
			writeErr = writeCollection(w, "HSET", snap.Key, pairs)
		case store.TypeSet:
			writeErr = writeCollection(w, "SADD", snap.Key, snap.SetVal)
		}
		if writeErr != nil {
			f.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("persistence: writing RDB entry for key %q: %w", snap.Key, writeErr)
		}

		if !snap.ExpiresAt.IsZero() {
			ms := snap.ExpiresAt.UnixMilli()
			if err := writeCommand(w, "PEXPIREAT", snap.Key, fmt.Sprintf("%d", ms)); err != nil {
				f.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("persistence: writing RDB TTL for key %q: %w", snap.Key, err)
			}
		}
	}

	if err := w.Flush(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("persistence: flushing RDB: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("persistence: syncing RDB: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("persistence: closing RDB temp file: %w", err)
	}

	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("persistence: finalizing RDB (rename): %w", err)
	}
	syncDir(dir)
	return nil
}

// LoadRDB reads the snapshot at path and replays it through disp/ctx to
// reconstruct store state. Same replay mechanism as AOF, and the same
// Propagate-must-be-nil safety rule applies.
func LoadRDB(path string, disp *command.Dispatcher, ctx *command.Context) (commandsApplied int, err error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("persistence: opening RDB for load: %w", err)
	}
	defer f.Close()

	if ctx.Propagate != nil {
		return 0, fmt.Errorf("persistence: refusing RDB load with non-nil Propagate (would corrupt AOF/replication stream)")
	}

	// Commands must be applied as they originally were, even if TTLs set
	// earlier in the file have elapsed since.
	defer ctx.Store.SetPassiveExpiry(ctx.Store.SetPassiveExpiry(true))
	defer func(prev bool) { ctx.Replaying = prev }(ctx.Replaying)
	ctx.Replaying = true

	reader := resp.NewReader(f)
	for {
		val, rerr := reader.Read()
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			return commandsApplied, fmt.Errorf("persistence: RDB load stopped at entry %d: %w", commandsApplied, rerr)
		}
		argv, serr := val.AsStrings()
		if serr != nil {
			return commandsApplied, fmt.Errorf("persistence: malformed RDB entry at %d: %w", commandsApplied, serr)
		}
		reply := disp.Dispatch(ctx, argv)
		if reply.Type == resp.Error {
			return commandsApplied, fmt.Errorf("persistence: RDB load entry %d (%v) failed: %s", commandsApplied, argv, reply.Str)
		}
		commandsApplied++
	}
	return commandsApplied, nil
}

// writeCommand is a small helper to build and write one RESP array
// command (name + args) in one call.
func writeCommand(w *resp.Writer, name string, args ...string) error {
	elems := make([]resp.Value, 0, len(args)+1)
	elems = append(elems, resp.BulkStringValue(name))
	for _, a := range args {
		elems = append(elems, resp.BulkStringValue(a))
	}
	return w.WriteNoFlush(resp.ArrayValue(elems))
}
