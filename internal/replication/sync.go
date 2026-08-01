package replication

import (
	"fmt"
	"io"
	"os"
	"strconv"

	"verdis-go/internal/persistence"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// Wire protocol for the sync handshake, deliberately kept simple:
//
//   Replica -> Master:  ["PSYNC", "<lastOffset>"]   (lastOffset "-1" if
//                                                     replica has never
//                                                     synced before)
//
//   Master -> Replica, partial resync possible:
//       +CONTINUE\r\n
//       <raw backlog bytes, which are themselves already valid RESP
//        commands — the replica's normal streamLoop just keeps reading
//        and applying them, no special-case parsing needed>
//
//   Master -> Replica, full resync required:
//       +FULLRESYNC <offset>\r\n
//       $<len>\r\n<RDB snapshot bytes>\r\n     (one bulk string carrying
//                                                the whole snapshot)
//       <then live stream begins, same as partial>
//
// This intentionally mirrors real Redis's PSYNC/FULLRESYNC/CONTINUE
// handshake shape, simplified (no replication ID, since we only support
// a single master per replica rather than a full topology with
// failover/promotion).

// performHandshake is run by a Replica (replica.go) against a freshly
// dialed connection to its master. It requests a sync at lastOffset,
// handles whichever response the master gives, and returns the offset
// the replica is now caught up to.
func performHandshake(reader *resp.Reader, writer *resp.Writer, lastOffset int64) (newOffset int64, rdbPath string, err error) {
	offsetArg := "-1"
	if lastOffset >= 0 {
		offsetArg = strconv.FormatInt(lastOffset, 10)
	}
	req := resp.ArrayValue([]resp.Value{
		resp.BulkStringValue("PSYNC"),
		resp.BulkStringValue(offsetArg),
	})
	if err := writer.Write(req); err != nil {
		return 0, "", fmt.Errorf("sending PSYNC: %w", err)
	}

	reply, err := reader.Read()
	if err != nil {
		return 0, "", fmt.Errorf("reading sync reply: %w", err)
	}
	if reply.Type != resp.SimpleString {
		return 0, "", fmt.Errorf("unexpected sync reply type %q", string(reply.Type))
	}

	switch {
	case reply.Str == "CONTINUE":
		return lastOffset, "", nil

	case len(reply.Str) > len("FULLRESYNC") && reply.Str[:len("FULLRESYNC")] == "FULLRESYNC":
		var offset int64
		if _, err := fmt.Sscanf(reply.Str, "FULLRESYNC %d", &offset); err != nil {
			return 0, "", fmt.Errorf("parsing FULLRESYNC reply %q: %w", reply.Str, err)
		}

		rdbVal, err := reader.Read()
		if err != nil {
			return 0, "", fmt.Errorf("reading RDB payload: %w", err)
		}
		if rdbVal.Type != resp.BulkString || rdbVal.IsNull {
			return 0, "", fmt.Errorf("expected RDB bulk string payload, got type %q", string(rdbVal.Type))
		}

		tmp, err := os.CreateTemp("", "replica-fullsync-*.rdb")
		if err != nil {
			return 0, "", fmt.Errorf("creating temp file for RDB payload: %w", err)
		}
		if _, err := tmp.WriteString(rdbVal.Str); err != nil {
			tmp.Close()
			os.Remove(tmp.Name())
			return 0, "", fmt.Errorf("writing RDB payload to temp file: %w", err)
		}
		tmp.Close()

		return offset, tmp.Name(), nil

	default:
		return 0, "", fmt.Errorf("unrecognized sync reply %q", reply.Str)
	}
}

// HandleSyncRequest is run on the master side (called from the server's
// connection handler when a client sends PSYNC). It decides whether a
// partial resync is possible and responds accordingly. After this
// returns successfully, the caller should call Master.AttachReplica on
// the same connection to begin live streaming — HandleSyncRequest only
// covers the handshake + optional snapshot/backlog catch-up.
func HandleSyncRequest(conn io.Writer, m *Master, s *store.Store, rdbTempPath string, requestedOffset int64) error {
	w := resp.NewWriter(conn)

	if requestedOffset >= 0 {
		if data, ok := m.GetBacklogSince(requestedOffset); ok {
			if err := w.WriteSimpleString("CONTINUE"); err != nil {
				return fmt.Errorf("writing CONTINUE reply: %w", err)
			}
			if _, err := conn.Write(data); err != nil {
				return fmt.Errorf("writing backlog catch-up data: %w", err)
			}
			return nil
		}
		// Requested offset no longer in the backlog — fall through to
		// full resync below.
	}

	// Full resync: snapshot current state to a temp file, send it as
	// one bulk string, then the caller starts live streaming from
	// whatever offset the backlog is at right now.
	currentOffset := m.BacklogOffset()
	if err := persistence.SaveRDB(rdbTempPath, s); err != nil {
		return fmt.Errorf("saving snapshot for full resync: %w", err)
	}
	defer os.Remove(rdbTempPath)

	rdbBytes, err := os.ReadFile(rdbTempPath)
	if err != nil {
		return fmt.Errorf("reading snapshot for full resync: %w", err)
	}

	if err := w.WriteSimpleString(fmt.Sprintf("FULLRESYNC %d", currentOffset)); err != nil {
		return fmt.Errorf("writing FULLRESYNC reply: %w", err)
	}
	if err := w.WriteBulkString(string(rdbBytes)); err != nil {
		return fmt.Errorf("writing RDB payload: %w", err)
	}
	return nil
}
