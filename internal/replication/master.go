package replication

import (
	"bytes"
	"io"
	"sync"

	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// Master tracks every currently-connected replica and propagates write
// commands to all of them as they happen, while also feeding the same
// stream into the Backlog so briefly-disconnected replicas can catch up
// without a full resync.
type Master struct {
	mu       sync.RWMutex
	store    *store.Store
	backlog  *Backlog
	replicas map[uint64]*replicaHandle
	nextID   uint64
}

// replicaHandle is the master's-eye view of one connected replica: an
// outbound byte stream plus enough state to track how far behind it is.
type replicaHandle struct {
	id     uint64
	w      io.Writer
	sendCh chan []byte // buffered; writes to the replica happen off the
	// critical path of Propagate so one slow replica
	// can't stall writes to every other replica or
	// to the master's own clients
	closeCh chan struct{}
}

// NewMaster creates a Master backed by s, with a replication backlog of
// backlogSize bytes.
func NewMaster(s *store.Store, backlogSize int) *Master {
	return &Master{
		store:    s,
		backlog:  NewBacklog(backlogSize),
		replicas: make(map[uint64]*replicaHandle),
	}
}

// AttachReplica registers a new replica connection for streaming. This
// is called by the server layer after the initial full-sync handshake
// (internal/replication/sync.go) has already sent the replica an RDB
// snapshot — from this point on, the replica just needs the live write
// stream. Returns a detach function the caller should run (typically via
// defer) when the replica connection closes.
func (m *Master) AttachReplica(w io.Writer) (detach func()) {
	m.mu.Lock()
	m.nextID++
	id := m.nextID
	h := &replicaHandle{
		id:      id,
		w:       w,
		sendCh:  make(chan []byte, 256),
		closeCh: make(chan struct{}),
	}
	m.replicas[id] = h
	m.mu.Unlock()

	go h.writeLoop()

	return func() {
		m.mu.Lock()
		delete(m.replicas, id)
		m.mu.Unlock()
		close(h.closeCh)
	}
}

// writeLoop drains sendCh and writes to the underlying connection. Runs
// in its own goroutine per replica so a slow/stalled replica connection
// only backs up its own channel, never blocks Propagate for anyone else.
func (h *replicaHandle) writeLoop() {
	for {
		select {
		case data := <-h.sendCh:
			// Best-effort write; if it fails the connection is dead and
			// the server layer's read loop will notice and call detach.
			_, _ = h.w.Write(data)
		case <-h.closeCh:
			return
		}
	}
}

// Propagate encodes name+args as a RESP command and sends it to every
// attached replica, while also recording it in the backlog. This is the
// function that gets wired into command.Context.Propagate by main.go —
// every successful write command flows through here.
func (m *Master) Propagate(name string, args []string) {
	elems := make([]resp.Value, 0, len(args)+1)
	elems = append(elems, resp.BulkStringValue(name))
	for _, a := range args {
		elems = append(elems, resp.BulkStringValue(a))
	}
	encoded := encodeRESP(resp.ArrayValue(elems))

	m.backlog.Write(encoded)

	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, h := range m.replicas {
		select {
		case h.sendCh <- encoded:
		default:
			// Replica's send buffer is full — it's falling badly behind.
			// Drop this update for it rather than blocking every other
			// replica/client waiting on this lock. The replica will be
			// inconsistent until it reconnects and does a resync (partial
			// if still within the backlog window, full otherwise) — this
			// mirrors real Redis's behavior of eventually disconnecting a
			// replica that can't keep up, rather than the master
			// blocking indefinitely for it.
		}
	}
}

// ReplicaCount returns how many replicas are currently attached —
// useful for dashboard/INFO-style introspection.
func (m *Master) ReplicaCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.replicas)
}

// BacklogOffset returns the current replication stream offset, which a
// new replica needs as the starting point once its full sync completes.
func (m *Master) BacklogOffset() int64 {
	return m.backlog.CurrentOffset()
}

// GetBacklogSince exposes the backlog's partial-resync lookup to the
// sync handshake logic (sync.go).
func (m *Master) GetBacklogSince(offset int64) (data []byte, ok bool) {
	return m.backlog.GetSince(offset)
}

// encodeRESP serializes a single Value to its RESP wire bytes using an
// in-memory buffer, so Propagate can hand identical bytes to both the
// backlog and every replica's send channel without re-encoding per
// destination.
func encodeRESP(v resp.Value) []byte {
	var buf bytes.Buffer
	w := resp.NewWriter(&buf)
	_ = w.Write(v)
	return buf.Bytes()
}
