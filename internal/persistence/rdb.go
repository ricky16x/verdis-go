package persistence

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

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
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	f, err := os.CreateTemp(dir, base+".tmp-*")
	if err != nil {
		return fmt.Errorf("persistence: creating RDB temp file: %w", err)
	}
	tmpPath := f.Name()

	w := resp.NewWriter(f)
	now := time.Now()

	for _, snap := range entries {
		if !snap.ExpiresAt.IsZero() && !snap.ExpiresAt.After(now) {
			continue
		}

		var writeErr error
		switch snap.Type {
		case store.TypeString:
			writeErr = writeCommand(w, "SET", snap.Key, snap.StrVal)
		case store.TypeList:
			if len(snap.ListVal) > 0 {
				writeErr = writeCommand(w, "RPUSH", append([]string{snap.Key}, snap.ListVal...)...)
			}
		case store.TypeHash:
			if len(snap.HashVal) > 0 {
				args := make([]string, 0, 1+len(snap.HashVal)*2)
				args = append(args, snap.Key)
				for fk, fv := range snap.HashVal {
					args = append(args, fk, fv)
				}
				writeErr = writeCommand(w, "HSET", args...)
			}
		case store.TypeSet:
			if len(snap.SetVal) > 0 {
				writeErr = writeCommand(w, "SADD", append([]string{snap.Key}, snap.SetVal...)...)
			}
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
