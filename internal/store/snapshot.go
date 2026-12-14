package store

import "time"

// EntrySnapshot is a race-free copy of a single key's value and expiration
// metadata. A large collection is delivered as several parts with the same
// Key, to be appended in order; only the last one carries ExpiresAt.
type EntrySnapshot struct {
	Key       string
	Type      DataType
	StrVal    string
	ListVal   []string
	HashVal   map[string]string
	SetVal    []string
	ExpiresAt time.Time
}

// snapshotBatch is how many values (collection elements count individually)
// are copied before a shard's lock is released to let clients through.
// Collections larger than this are copied in parts, see bigCopy.
const snapshotBatch = 256

// shardSnapshot is a shard's part in a running StreamSnapshot.
//
// The snapshot must show the data as it was at one instant, without stopping
// writes while it is copied. So each entry records the epoch in which it was
// last captured or created. An entry from an older epoch still holds its
// value from the instant the snapshot began, and is copied either when the
// snapshot reaches it or just before a write changes it, whichever is first.
// All fields are guarded by the shard's lock.
type shardSnapshot struct {
	epoch     uint64
	active    bool
	data      map[string]*Entry // the map as of the start; survives a Flush
	preserved []EntrySnapshot   // copied by writers, not yet emitted
	big       []*bigCopy        // started by writers, not yet worked through
}

// preserve must be called before any change to key's entry e.
func (sh *shard) preserve(key string, e *Entry) {
	if sh.snap.active && e.epoch != sh.snap.epoch {
		if e.elements() > snapshotBatch {
			sh.snap.big = append(sh.snap.big, newBigCopy(key, e))
		} else {
			sh.snap.preserved = append(sh.snap.preserved, copyEntry(key, e))
		}
		e.epoch = sh.snap.epoch
	}
}

// StreamSnapshot passes a point-in-time copy of the whole store to emit, in
// batches. Writes carry on meanwhile and don't affect the result. The
// instant is set inside freeze, which must run its argument while no write
// command is executing; that takes constant time however large the store is.
// onStart, if non-nil, runs at that same instant.
//
// Expired keys that are still in memory are included: commands later in the
// log may refer to them, and the log carries a DEL once they are removed.
//
// emit runs without any locks held and must not retain the batch. Snapshots
// run one at a time; a second call waits for the first.
func (s *Store) StreamSnapshot(freeze func(fn func()), onStart func(), emit func(batch []EntrySnapshot) error) error {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()

	freeze(func() {
		for _, sh := range s.shards {
			sh.mu.Lock()
			sh.snap = shardSnapshot{epoch: sh.snap.epoch + 1, active: true, data: sh.data}
			sh.mu.Unlock()
		}
		if onStart != nil {
			onStart()
		}
	})

	var err error
	for _, sh := range s.shards {
		if err == nil {
			err = sh.stream(emit)
		}
		// Also on failure: stop writers from preserving entries.
		sh.mu.Lock()
		for _, c := range sh.snap.big {
			c.entry.copying = nil
		}
		sh.snap = shardSnapshot{epoch: sh.snap.epoch}
		sh.mu.Unlock()
	}
	return err
}

func (sh *shard) stream(emit func([]EntrySnapshot) error) error {
	var batch []EntrySnapshot
	cost := 0

	sh.mu.Lock()
	// flush emits what has been collected with the lock released.
	flush := func() error {
		batch = append(batch, sh.snap.preserved...)
		sh.snap.preserved = nil
		if len(batch) == 0 {
			return nil
		}
		sh.mu.Unlock()
		err := emit(batch)
		clear(batch)
		batch, cost = batch[:0], 0
		sh.mu.Lock()
		return err
	}
	defer sh.mu.Unlock()

	copyBig := func(c *bigCopy) error {
		defer func() { c.entry.copying = nil }() // also on failure
		return sh.copyBig(c, func(part EntrySnapshot) error {
			batch = append(batch, part)
			return flush()
		})
	}

	// Other goroutines may change the map while flush has the lock released.
	// That is fine: every access is under the lock, and Go defines ranging
	// over a map modified along the way. Entries deleted before being reached
	// are skipped, but their deletion preserved them; entries added may show
	// up, but carry the current epoch.
	for key, e := range sh.snap.data {
		if e.epoch == sh.snap.epoch {
			continue
		}
		e.epoch = sh.snap.epoch
		if e.elements() > snapshotBatch {
			if err := copyBig(newBigCopy(key, e)); err != nil {
				return err
			}
			continue
		}
		batch = append(batch, copyEntry(key, e))
		if cost += e.elements(); cost >= snapshotBatch {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	// Every entry is of the current epoch now, so nothing is added to big or
	// preserved from here on.
	for len(sh.snap.big) > 0 {
		c := sh.snap.big[0]
		sh.snap.big = sh.snap.big[1:]
		if err := copyBig(c); err != nil {
			return err
		}
	}
	return flush()
}

func (e *Entry) elements() int {
	switch e.Type {
	case TypeList:
		return e.Value.(*list).length
	case TypeHash:
		return len(e.Value.(map[string]string))
	case TypeSet:
		return len(e.Value.(map[string]struct{}))
	default:
		return 1
	}
}

func copyEntry(key string, e *Entry) EntrySnapshot {
	snap := EntrySnapshot{Key: key, Type: e.Type, ExpiresAt: e.ExpiresAt}
	switch e.Type {
	case TypeString:
		snap.StrVal = e.Value.(string)
	case TypeList:
		snap.ListVal = e.Value.(*list).toSlice()
	case TypeHash:
		src := e.Value.(map[string]string)
		snap.HashVal = make(map[string]string, len(src))
		for f, v := range src {
			snap.HashVal[f] = v
		}
	case TypeSet:
		src := e.Value.(map[string]struct{})
		snap.SetVal = make([]string, 0, len(src))
		for m := range src {
			snap.SetVal = append(snap.SetVal, m)
		}
	}
	return snap
}

// Snapshot collects a whole StreamSnapshot in memory, one entry per key.
// Callers that need it to line up with other state must make sure no writes
// are running.
func (s *Store) Snapshot() []EntrySnapshot {
	var parts []EntrySnapshot
	_ = s.StreamSnapshot(func(fn func()) { fn() }, nil, func(batch []EntrySnapshot) error {
		parts = append(parts, batch...)
		return nil
	})
	return merge(parts)
}

// merge joins the parts of collections that were copied piecemeal.
func merge(parts []EntrySnapshot) []EntrySnapshot {
	var out []EntrySnapshot
	index := make(map[string]int, len(parts))
	for _, part := range parts {
		i, ok := index[part.Key]
		if !ok {
			index[part.Key] = len(out)
			out = append(out, part)
			continue
		}
		whole := &out[i]
		whole.ListVal = append(whole.ListVal, part.ListVal...)
		whole.SetVal = append(whole.SetVal, part.SetVal...)
		for f, v := range part.HashVal {
			whole.HashVal[f] = v
		}
		whole.ExpiresAt = part.ExpiresAt
	}
	return out
}
