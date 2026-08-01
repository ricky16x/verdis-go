package persistence

import (
	"fmt"
	"io"
	"os"

	"verdis-go/internal/command"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// RDB implements point-in-time snapshotting: dump the entire current
// keyspace to a file in one pass, and reload it later to reconstruct
// state instantly (no command replay needed, just "read the data back").
//
// Format choice: rather than inventing a custom binary layout (which is
// what real Redis actually does, and is meaningfully more compact), this
// snapshot is encoded using the *same* RESP command format as the AOF —
// one write command per key representing its final value, followed by
// an EXPIRE if the key has a TTL. This is a deliberate simplicity
// tradeoff: it reuses the exact same resp.Reader/Writer and
// command.Dispatcher infrastructure as AOF replay, so there's no second
// parser to write or maintain. The real architectural difference from
// AOF isn't the wire format, it's what gets written: AOF logs every
// write as it happens (history), RDB logs only the final state of each
// key once (a compacted snapshot) — so RDB is always small and fast to
// load regardless of how much write history led to that state, which is
// the actual property that matters for fast restarts and replica
// full-sync.
func SaveRDB(path string, s *store.Store) error {
	tmpPath := path + ".tmp"
	f, err := os.Create(tmpPath)
	if err != nil {
		return fmt.Errorf("persistence: creating RDB temp file: %w", err)
	}

	w := resp.NewWriter(f)
	keys := s.Keys()

	for _, key := range keys {
		e, ok := s.Get(key)
		if !ok {
			continue // expired between Keys() and Get() — skip, harmless
		}

		var writeErr error
		switch e.Type {
		case store.TypeString:
			val, ok, err := s.GetString(key)
			if err == nil && ok {
				writeErr = writeCommand(w, "SET", key, val)
			}
		case store.TypeList:
			vals, err := s.LRange(key, 0, -1)
			if err == nil && len(vals) > 0 {
				writeErr = writeCommand(w, "RPUSH", append([]string{key}, vals...)...)
			}
		case store.TypeHash:
			fields, err := s.HGetAll(key)
			if err == nil && len(fields) > 0 {
				args := []string{key}
				for f, v := range fields {
					args = append(args, f, v)
				}
				writeErr = writeCommand(w, "HSET", args...)
			}
		case store.TypeSet:
			members, err := s.SMembers(key)
			if err == nil && len(members) > 0 {
				writeErr = writeCommand(w, "SADD", append([]string{key}, members...)...)
			}
		}
		if writeErr != nil {
			f.Close()
			os.Remove(tmpPath)
			return fmt.Errorf("persistence: writing RDB entry for key %q: %w", key, writeErr)
		}

		// Preserve TTL, if any, as a trailing EXPIRE for this key.
		if ttl, hasTTL, exists := s.TTL(key); exists && hasTTL {
			secs := int64(ttl.Seconds())
			if secs < 1 {
				secs = 1 // don't write EXPIRE 0 for a key that's about to expire anyway
			}
			if err := writeCommand(w, "EXPIRE", key, fmt.Sprintf("%d", secs)); err != nil {
				f.Close()
				os.Remove(tmpPath)
				return fmt.Errorf("persistence: writing RDB TTL for key %q: %w", key, err)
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

	// Atomic rename: readers/loaders only ever see either the old
	// complete file or the new complete file, never a half-written one —
	// important since this can run while the server is live (background
	// save), and a crash mid-write must never leave a corrupt RDB behind.
	if err := os.Rename(tmpPath, path); err != nil {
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
