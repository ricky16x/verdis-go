package persistence

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"verdis-go/internal/command"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// SaveRDB writes a point-in-time snapshot of s to path atomically via a
// unique temp file + rename.
func SaveRDB(path string, s *store.Store) error {
	return SaveRDBAt(path, s, func(fn func()) { fn() }, nil)
}

// SaveRDBAt is SaveRDB for use while clients are writing. See
// store.StreamSnapshot for freeze and onStart.
func SaveRDBAt(path string, s *store.Store, freeze func(fn func()), onStart func()) error {
	return saveSnapshot(path, false, func(emit func([]store.EntrySnapshot) error) error {
		return s.StreamSnapshot(freeze, onStart, emit)
	})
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

// saveSnapshot writes the entries that stream emits to path.
func saveSnapshot(path string, withReset bool, stream func(emit func([]store.EntrySnapshot) error) error) error {
	dir := filepath.Dir(path)
	base := filepath.Base(path)
	f, err := os.CreateTemp(dir, base+".tmp-*")
	if err != nil {
		return fmt.Errorf("persistence: creating RDB temp file: %w", err)
	}
	tmpPath := f.Name()

	w := resp.NewWriter(f)
	err = nil
	if withReset {
		err = writeCommand(w, resetCommand)
	}
	if err == nil {
		err = stream(func(batch []store.EntrySnapshot) error {
			for _, snap := range batch {
				if err := writeEntry(w, snap); err != nil {
					return fmt.Errorf("key %q: %w", snap.Key, err)
				}
			}
			return nil
		})
	}
	if err != nil {
		f.Close()
		os.Remove(tmpPath)
		return fmt.Errorf("persistence: writing snapshot: %w", err)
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

// writeEntry writes the commands that recreate one key. An expired key is
// written too: a later command in the AOF/replication stream may extend it.
func writeEntry(w *resp.Writer, snap store.EntrySnapshot) error {
	var err error
	switch snap.Type {
	case store.TypeString:
		err = writeCommand(w, "SET", snap.Key, snap.StrVal)
	case store.TypeList:
		err = writeCollection(w, "RPUSH", snap.Key, snap.ListVal)
	case store.TypeHash:
		pairs := make([]string, 0, len(snap.HashVal)*2)
		for f, v := range snap.HashVal {
			pairs = append(pairs, f, v)
		}
		err = writeCollection(w, "HSET", snap.Key, pairs)
	case store.TypeSet:
		err = writeCollection(w, "SADD", snap.Key, snap.SetVal)
	}
	if err == nil && !snap.ExpiresAt.IsZero() {
		err = writeCommand(w, "PEXPIREAT", snap.Key, strconv.FormatInt(snap.ExpiresAt.UnixMilli(), 10))
	}
	return err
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
