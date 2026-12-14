package replication

import (
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"

	"verdis-go/internal/command"
	"verdis-go/internal/persistence"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// Wire protocol for the sync handshake:
//
//   Replica -> Master:  ["PSYNC", "<replID>", "<lastOffset>"]
//                       ("?" and "-1" if replica has never synced before)
//
//   Master -> Replica, partial resync possible:
//       +CONTINUE <replID>\r\n
//       <raw backlog bytes>
//
//   Master -> Replica, full resync required:
//       +FULLRESYNC <replID> <offset>\r\n
//       $<len>\r\n<RDB snapshot bytes>\r\n
//       <then live stream begins>

func performHandshake(reader *resp.Reader, writer *resp.Writer, replID string, lastOffset int64) (newReplID string, newOffset int64, rdbPath string, err error) {
	if replID == "" {
		replID = "?"
	}
	offsetArg := "-1"
	if lastOffset >= 0 {
		offsetArg = strconv.FormatInt(lastOffset, 10)
	}
	req := resp.ArrayValue([]resp.Value{
		resp.BulkStringValue("PSYNC"),
		resp.BulkStringValue(replID),
		resp.BulkStringValue(offsetArg),
	})
	if err := writer.Write(req); err != nil {
		return "", 0, "", fmt.Errorf("sending PSYNC: %w", err)
	}

	reply, err := reader.Read()
	if err != nil {
		return "", 0, "", fmt.Errorf("reading sync reply: %w", err)
	}
	if reply.Type != resp.SimpleString {
		return "", 0, "", fmt.Errorf("unexpected sync reply type %q", string(reply.Type))
	}

	fields := strings.Fields(reply.Str)
	if len(fields) == 0 {
		return "", 0, "", fmt.Errorf("empty sync reply")
	}

	switch fields[0] {
	case "CONTINUE":
		resID := replID
		if len(fields) >= 2 {
			resID = fields[1]
		}
		return resID, lastOffset, "", nil

	case "FULLRESYNC":
		if len(fields) < 3 {
			return "", 0, "", fmt.Errorf("malformed FULLRESYNC reply %q", reply.Str)
		}
		resID := fields[1]
		offset, err := strconv.ParseInt(fields[2], 10, 64)
		if err != nil {
			return "", 0, "", fmt.Errorf("parsing FULLRESYNC offset %q: %w", reply.Str, err)
		}

		reader.SetMaxBulkLen(math.MaxInt)
		rdbVal, err := reader.Read()
		reader.SetMaxBulkLen(resp.DefaultMaxBulkLen)
		if err != nil {
			return "", 0, "", fmt.Errorf("reading RDB payload: %w", err)
		}
		if rdbVal.Type != resp.BulkString || rdbVal.IsNull {
			return "", 0, "", fmt.Errorf("expected RDB bulk string payload, got type %q", string(rdbVal.Type))
		}

		tmp, err := os.CreateTemp("", "replica-fullsync-*.rdb")
		if err != nil {
			return "", 0, "", fmt.Errorf("creating temp file for RDB payload: %w", err)
		}
		if _, err := tmp.WriteString(rdbVal.Str); err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
			return "", 0, "", fmt.Errorf("writing RDB payload to temp file: %w", err)
		}
		tmp.Close()

		return resID, offset, tmp.Name(), nil

	default:
		return "", 0, "", fmt.Errorf("unrecognized sync reply %q", reply.Str)
	}
}

// HandleSyncRequest runs the master-side sync handshake and atomically
// attaches the replica to Master for live streaming, returning a detach
// function that must be called when the replica connection closes.
func HandleSyncRequest(conn io.Writer, m *Master, s *store.Store, disp *command.Dispatcher, requestedReplID string, requestedOffset int64) (detach func(), err error) {
	w := resp.NewWriter(conn)

	if requestedReplID == m.replID && requestedOffset >= 0 {
		m.mu.Lock()
		data, ok := m.backlog.GetSince(requestedOffset)
		var h *replicaHandle
		if ok {
			h, detach = m.attachLocked(conn, false)
		}
		m.mu.Unlock()

		if ok {
			if err := w.WriteSimpleString("CONTINUE " + m.replID); err != nil {
				detach()
				return nil, fmt.Errorf("writing CONTINUE reply: %w", err)
			}
			if _, err := conn.Write(data); err != nil {
				detach()
				return nil, fmt.Errorf("writing backlog catch-up data: %w", err)
			}
			h.start()
			return detach, nil
		}
	}

	// Full resync: the snapshot, the backlog offset and attaching the replica
	// must all refer to the same instant, so no writes are lost or applied
	// twice. Later writes queue up for the replica until h.start().
	var currentOffset int64
	var h *replicaHandle
	onStart := func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		currentOffset = m.backlog.CurrentOffset()
		h, detach = m.attachLocked(conn, false)
	}
	freeze := func(fn func()) { fn() }
	if disp != nil {
		freeze = disp.WithWriteLock
	}

	tmpFile, err := os.CreateTemp("", "verdis-sync-*.rdb")
	if err != nil {
		return nil, fmt.Errorf("creating temp file for full resync: %w", err)
	}
	tmpPath := tmpFile.Name()
	tmpFile.Close()
	defer os.Remove(tmpPath)

	if err := persistence.SaveRDBAt(tmpPath, s, freeze, onStart); err != nil {
		if detach != nil {
			detach()
		}
		return nil, fmt.Errorf("saving snapshot for full resync: %w", err)
	}

	if err := sendSnapshot(conn, w, tmpPath, fmt.Sprintf("FULLRESYNC %s %d", m.replID, currentOffset)); err != nil {
		detach()
		return nil, err
	}

	h.start()
	return detach, nil
}

// sendSnapshot writes the sync reply followed by the file at path as one bulk
// string, streaming it so the dataset isn't held in memory a second time.
func sendSnapshot(conn io.Writer, w *resp.Writer, path, reply string) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("opening snapshot for full resync: %w", err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("reading snapshot size: %w", err)
	}

	if err := w.WriteSimpleString(reply); err != nil {
		return fmt.Errorf("writing FULLRESYNC reply: %w", err)
	}
	if _, err := fmt.Fprintf(conn, "$%d\r\n", info.Size()); err != nil {
		return fmt.Errorf("writing RDB header: %w", err)
	}
	if _, err := io.Copy(conn, f); err != nil {
		return fmt.Errorf("writing RDB payload: %w", err)
	}
	if _, err := io.WriteString(conn, "\r\n"); err != nil {
		return fmt.Errorf("writing RDB terminator: %w", err)
	}
	return nil
}
