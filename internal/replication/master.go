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
	closeOnce sync.Once
	startOnce sync.Once

	mu      sync.Mutex
	cond    *sync.Cond // signaled when queue or closed changes
	queue   [][]byte   // encoded commands waiting to be sent
	pending int        // bytes queued or being written
	closed  bool
}

// maxReplicaPending bounds how much unsent data is held for one replica
// before it is disconnected. It has to absorb every write made while a full
// sync snapshot is being transferred, so it is sized in bytes and generous,
// like Redis's default replica output buffer limit.
const maxReplicaPending = 256 * 1024 * 1024

// enqueue queues data for sending. It returns false if the replica is closed
// or too far behind.
func (h *replicaHandle) enqueue(data []byte) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.pending+len(data) > maxReplicaPending {
		return false
	}
	h.queue = append(h.queue, data)
	h.pending += len(data)
	h.cond.Signal()
	return true
}

func (h *replicaHandle) start() {
	h.startOnce.Do(func() {
		go h.writeLoop()
	})
}

func (h *replicaHandle) close() {
	h.closeOnce.Do(func() {
		h.mu.Lock()
		h.closed = true
		h.queue = nil
		h.cond.Broadcast()
		h.mu.Unlock()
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
		id:     id,
		w:      w,
		closer: closer,
	}
	h.cond = sync.NewCond(&h.mu)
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

// writeLoop drains the queue and writes to the underlying connection.
func (h *replicaHandle) writeLoop() {
	for {
		h.mu.Lock()
		for len(h.queue) == 0 && !h.closed {
			h.cond.Wait()
		}
		if h.closed {
			h.mu.Unlock()
			return
		}
		batch := h.queue
		h.queue = nil
		h.mu.Unlock()

		for _, data := range batch {
			if _, err := h.w.Write(data); err != nil {
				h.close()
				return
			}
			h.mu.Lock()
			h.pending -= len(data)
			h.mu.Unlock()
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
		if !h.enqueue(encoded) {
			// Replica is closed or its send buffer is full — disconnect it so it will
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
