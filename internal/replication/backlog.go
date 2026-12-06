// Package replication implements master-replica synchronization:
// a replica connects to a master, receives a full snapshot to bootstrap
// its state, then a live stream of write commands to stay in sync. If a
// replica briefly disconnects and reconnects, it can often resume from
// where it left off (partial resync) instead of re-transferring the
// entire dataset (full resync) — that's what this file exists for.
package replication

import "sync"

// Backlog is a fixed-size ring buffer holding the most recent bytes of
// the replication stream (every propagated write command, RESP-encoded,
// concatenated). Each byte in the stream has a monotonically increasing
// offset — the same concept as real Redis's replication offset.
//
// When a replica reconnects, it tells the master the offset it last
// applied. If that offset still exists in the backlog, the master can
// send just the missing bytes (partial resync — fast). If the offset
// has already been overwritten (the replica was gone too long, or the
// backlog is too small), the master must fall back to a full resync
// (send a fresh RDB snapshot + start streaming from "now").
//
// This is the single feature that separates a toy replication
// implementation from something closer to production-grade: naive
// replication just always does a full resync on reconnect, which is
// correct but expensive on a large dataset even for a replica that was
// only offline for a second or two.
type Backlog struct {
	mu sync.Mutex

	buf         []byte
	size        int   // capacity of buf
	writePos    int   // next write position within buf, wraps around
	startOffset int64 // stream offset represented by buf[writePos] right after a wrap, i.e. the oldest byte still available
	endOffset   int64 // stream offset of the next byte that will be written
	full        bool  // true once we've wrapped around at least once
}

// NewBacklog creates a backlog with the given byte capacity. Real Redis
// defaults to 1MB (repl-backlog-size); that's a reasonable default here
// too — big enough to absorb a few seconds of write traffic on a
// moderately busy server, small enough not to matter memory-wise.
func NewBacklog(size int) *Backlog {
	return &Backlog{buf: make([]byte, size), size: size}
}

// Write appends data to the backlog, advancing endOffset. If data is
// larger than the remaining backlog capacity, only the tail of it that
// fits is kept — matches the intent of a ring buffer: we only guarantee
// "recent" history, not "all" history.
func (b *Backlog) Write(data []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if len(data) >= b.size {
		// data alone is bigger than the whole backlog — just keep the
		// tail of it and treat the backlog as entirely overwritten.
		origLen := int64(len(data))
		data = data[len(data)-b.size:]
		copy(b.buf, data)
		b.writePos = 0
		b.endOffset += origLen
		b.startOffset = b.endOffset - int64(b.size)
		b.full = true
		return
	}

	for _, byt := range data {
		b.buf[b.writePos] = byt
		b.writePos = (b.writePos + 1) % b.size
		if b.full {
			b.startOffset++
		}
		b.endOffset++
		if b.writePos == 0 {
			b.full = true
		}
	}
}

// CurrentOffset returns the stream offset of the next byte that will be
// written — i.e. "how far the stream has gotten so far." A newly
// connecting replica doing a full resync starts consuming the live
// stream from this offset.
func (b *Backlog) CurrentOffset() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.endOffset
}

// GetSince returns every byte from replicaOffset up to the current end
// of the backlog. ok is false if replicaOffset is no longer available
// (it's older than the oldest byte still retained, or is somehow ahead
// of the stream) — the caller must fall back to a full resync in that
// case.
func (b *Backlog) GetSince(replicaOffset int64) (data []byte, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if replicaOffset > b.endOffset {
		return nil, false // shouldn't happen with a well-behaved replica; be safe
	}
	oldest := b.startOffset
	if !b.full {
		oldest = 0
	}
	if replicaOffset < oldest {
		return nil, false // requested data has already been overwritten
	}
	if replicaOffset == b.endOffset {
		return []byte{}, true // fully caught up, nothing to send
	}

	n := int(b.endOffset - replicaOffset)
	out := make([]byte, n)
	// Compute where in the ring buffer replicaOffset's byte currently
	// lives, then read forward n bytes, wrapping as needed.
	readPos := (b.writePos - n%b.size + b.size) % b.size
	for i := 0; i < n; i++ {
		out[i] = b.buf[readPos]
		readPos = (readPos + 1) % b.size
	}
	return out, true
}
