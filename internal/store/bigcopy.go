package store

import "time"

// bigCopy is a point-in-time copy, in progress, of one collection too large
// to copy without holding up clients. The snapshot works through it in parts,
// releasing the shard lock in between. Every method that changes a collection
// in place first reports the affected elements here, so that those the copy
// hasn't reached yet are kept as they were. A collection that is deleted or
// replaced as a whole needs no reporting: nothing modifies it after that.
//
// Guarded by the shard's lock. Methods may be called on nil, meaning no copy
// is in progress.
type bigCopy struct {
	key       string
	entry     *Entry
	expiresAt time.Time

	// Lists only change at the ends, so what is left to copy is always one
	// contiguous run of nodes.
	next, last *listNode
	left       int
	shifted    []string // taken off the front of the run, in order
	popped     []string // taken off the back of the run, last element first

	// Hashes and sets: which elements are dealt with (copied, kept below, or
	// created after the snapshot began), and the kept originals.
	done        map[string]struct{}
	keptFields  map[string]string
	keptMembers []string
}

func newBigCopy(key string, e *Entry) *bigCopy {
	c := &bigCopy{key: key, entry: e, expiresAt: e.ExpiresAt}
	switch e.Type {
	case TypeList:
		l := e.Value.(*list)
		c.next, c.last, c.left = l.head, l.tail, l.length
	case TypeHash:
		c.done = make(map[string]struct{})
		c.keptFields = make(map[string]string)
	case TypeSet:
		c.done = make(map[string]struct{})
	}
	e.copying = c
	return c
}

func (c *bigCopy) advance() {
	c.next = c.next.next
	c.left--
}

func (c *bigCopy) beforePopFront(l *list) {
	if c != nil && c.left > 0 && l.head == c.next {
		c.shifted = append(c.shifted, l.head.val)
		c.advance()
	}
}

func (c *bigCopy) beforePopBack(l *list) {
	if c != nil && c.left > 0 && l.tail == c.last {
		c.popped = append(c.popped, l.tail.val)
		c.last = c.last.prev
		c.left--
	}
}

func (c *bigCopy) beforeField(h map[string]string, field string) {
	if c == nil {
		return
	}
	if _, ok := c.done[field]; ok {
		return
	}
	c.done[field] = struct{}{}
	if v, ok := h[field]; ok {
		c.keptFields[field] = v
	}
}

func (c *bigCopy) beforeMember(set map[string]struct{}, member string) {
	if c == nil {
		return
	}
	if _, ok := c.done[member]; ok {
		return
	}
	c.done[member] = struct{}{}
	if _, ok := set[member]; ok {
		c.keptMembers = append(c.keptMembers, member)
	}
}

// copyBig copies c's collection, calling emit with each part. emit may release
// the shard lock and let the collection change before returning.
func (sh *shard) copyBig(c *bigCopy, emit func(part EntrySnapshot) error) error {
	part := func() EntrySnapshot { return EntrySnapshot{Key: c.key, Type: c.entry.Type} }
	last := part()
	last.ExpiresAt = c.expiresAt

	switch c.entry.Type {
	case TypeList:
		for c.left > 0 {
			p := part()
			p.ListVal = c.shifted // these precede c.next
			c.shifted = nil
			for n := 0; n < snapshotBatch && c.left > 0; n++ {
				p.ListVal = append(p.ListVal, c.next.val)
				c.advance()
			}
			if err := emit(p); err != nil {
				return err
			}
		}
		last.ListVal = c.shifted
		for i := len(c.popped) - 1; i >= 0; i-- {
			last.ListVal = append(last.ListVal, c.popped[i])
		}

	case TypeHash:
		p := part()
		p.HashVal = make(map[string]string, snapshotBatch)
		for f, v := range c.entry.Value.(map[string]string) {
			if _, ok := c.done[f]; ok {
				continue
			}
			c.done[f] = struct{}{}
			p.HashVal[f] = v
			if len(p.HashVal) >= snapshotBatch {
				if err := emit(p); err != nil {
					return err
				}
				p.HashVal = make(map[string]string, snapshotBatch)
			}
		}
		if err := emit(p); err != nil {
			return err
		}
		last.HashVal = c.keptFields

	case TypeSet:
		p := part()
		for m := range c.entry.Value.(map[string]struct{}) {
			if _, ok := c.done[m]; ok {
				continue
			}
			c.done[m] = struct{}{}
			p.SetVal = append(p.SetVal, m)
			if len(p.SetVal) >= snapshotBatch {
				if err := emit(p); err != nil {
					return err
				}
				p.SetVal = nil
			}
		}
		if err := emit(p); err != nil {
			return err
		}
		last.SetVal = c.keptMembers
	}

	// Everything is accounted for. Detach before emit releases the lock.
	c.entry.copying = nil
	return emit(last)
}
