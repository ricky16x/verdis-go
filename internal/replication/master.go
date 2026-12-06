package replication

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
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
	mu       sync.Mutex
	replID   string
	store    *store.Store
	backlog  *Backlog
	replicas map[uint64]*replicaHandle
	nextID   uint64
}

// replicaHandle is the master's-eye view of one connected replica.
type replicaHandle struct {
	id        uint64
	w         io.Writer
	closer    io.Closer
	sendCh    chan []byte
	closeCh   chan struct{}
	closeOnce sync.Once
	startOnce sync.Once
}

func (h *replicaHandle) start() {
	h.startOnce.Do(func() {
		go h.writeLoop()
	})
}

func (h *replicaHandle) close() {
	h.closeOnce.Do(func() {
		close(h.closeCh)
		if h.closer != nil {
			_ = h.closer.Close()
		}
	})
}

// NewMaster creates a Master backed by s, with a replication backlog of
// backlogSize bytes and a fresh random replication ID.
func NewMaster(s *store.Store, backlogSize int) *Master {
	return &Master{
		replID:   generateReplID(),
		store:    s,
		backlog:  NewBacklog(backlogSize),
		replicas: make(map[uint64]*replicaHandle),
	}
}

func generateReplID() string {
	var b [20]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// ReplID returns this master's replication ID.
func (m *Master) ReplID() string {
	return m.replID
}

// attachLocked registers a replica handle while m.mu is held. If startLoop
// is true, writeLoop is started immediately; otherwise the caller must call
// h.start() after finishing the handshake on w.
func (m *Master) attachLocked(w io.Writer, startLoop bool) (*replicaHandle, func()) {
	m.nextID++
	id := m.nextID
	var closer io.Closer
	if c, ok := w.(io.Closer); ok {
		closer = c
	}
	h := &replicaHandle{
		id:      id,
		w:       w,
		closer:  closer,
		sendCh:  make(chan []byte, 1024),
		closeCh: make(chan struct{}),
	}
	m.replicas[id] = h
	if startLoop {
		h.start()
	}

	detach := func() {
		m.mu.Lock()
		delete(m.replicas, id)
		m.mu.Unlock()
		h.close()
	}
	return h, detach
}

// AttachReplica registers a new replica connection for live streaming.
func (m *Master) AttachReplica(w io.Writer) (detach func()) {
	m.mu.Lock()
	_, detach = m.attachLocked(w, true)
	m.mu.Unlock()
	return detach
}

// writeLoop drains sendCh and writes to the underlying connection.
func (h *replicaHandle) writeLoop() {
	for {
		select {
		case data := <-h.sendCh:
			if _, err := h.w.Write(data); err != nil {
				h.close()
				return
			}
		case <-h.closeCh:
			return
		}
	}
}

// Propagate encodes name+args as a RESP command, appends it to the
// backlog, and fans it out to every attached replica atomically under
// m.mu so backlog and replica ordering cannot diverge. If a replica's
// send buffer is full, that replica is disconnected so it will resync.
func (m *Master) Propagate(name string, args []string) {
	elems := make([]resp.Value, 0, len(args)+1)
	elems = append(elems, resp.BulkStringValue(name))
	for _, a := range args {
		elems = append(elems, resp.BulkStringValue(a))
	}
	encoded := encodeRESP(resp.ArrayValue(elems))

	m.mu.Lock()
	defer m.mu.Unlock()

	m.backlog.Write(encoded)

	for id, h := range m.replicas {
		select {
		case h.sendCh <- encoded:
		default:
			// Replica's send buffer is full — disconnect it so it will
			// reconnect and resync rather than silently diverging.
			delete(m.replicas, id)
			h.close()
		}
	}
}

// ReplicaCount returns how many replicas are currently attached.
func (m *Master) ReplicaCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.replicas)
}

// BacklogOffset returns the current replication stream offset.
func (m *Master) BacklogOffset() int64 {
	return m.backlog.CurrentOffset()
}

// GetBacklogSince exposes the backlog's partial-resync lookup.
func (m *Master) GetBacklogSince(offset int64) (data []byte, ok bool) {
	return m.backlog.GetSince(offset)
}

func encodeRESP(v resp.Value) []byte {
	var buf bytes.Buffer
	w := resp.NewWriter(&buf)
	_ = w.Write(v)
	return buf.Bytes()
}
