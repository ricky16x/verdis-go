package store

// Set values are stored as map[string]struct{} — Go's idiomatic
// representation of a set, since struct{} takes zero bytes and the map
// gives O(1) membership checks, matching what SADD/SISMEMBER/SREM need.

// SAdd adds one or more members to the set at key, creating it if it
// doesn't exist. Returns how many members were newly added (duplicates
// don't count), matching real Redis SADD's return value.
func (s *Store) SAdd(key string, members ...string) (added int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		var set map[string]struct{}
		if cur == nil {
			set = make(map[string]struct{}, len(members))
		} else {
			if cur.Type != TypeSet {
				return nil, ErrWrongType
			}
			set = cur.Value.(map[string]struct{})
		}
		for _, m := range members {
			if cur != nil {
				cur.copying.beforeMember(set, m)
			}
			if _, exists := set[m]; !exists {
				set[m] = struct{}{}
				added++
			}
		}
		if cur == nil {
			return &Entry{Type: TypeSet, Value: set}, nil
		}
		return cur, nil
	})
	return added, err
}

// SRem removes one or more members from the set at key, returning how
// many were actually present and removed. Empty set -> key deleted,
// same convention as lists/hashes.
func (s *Store) SRem(key string, members ...string) (removed int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur == nil {
			return nil, nil
		}
		if cur.Type != TypeSet {
			return nil, ErrWrongType
		}
		set := cur.Value.(map[string]struct{})
		for _, m := range members {
			cur.copying.beforeMember(set, m)
			if _, ok := set[m]; ok {
				delete(set, m)
				removed++
			}
		}
		if len(set) == 0 {
			return nil, nil
		}
		return cur, nil
	})
	return removed, err
}

// SIsMember reports whether member is in the set at key.
func (s *Store) SIsMember(key, member string) (bool, error) {
	var ok bool
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeSet {
			return ErrWrongType
		}
		_, ok = e.Value.(map[string]struct{})[member]
		return nil
	})
	return ok, err
}

// SMembers returns all members of the set at key, in no particular
// order (matching Go map iteration and real Redis's unordered SMEMBERS).
func (s *Store) SMembers(key string) ([]string, error) {
	var out []string
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeSet {
			return ErrWrongType
		}
		set := e.Value.(map[string]struct{})
		out = make([]string, 0, len(set))
		for m := range set {
			out = append(out, m)
		}
		return nil
	})
	return out, err
}

// SCard returns the number of members in the set at key, or 0 if it
// doesn't exist.
func (s *Store) SCard(key string) (int, error) {
	var n int
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeSet {
			return ErrWrongType
		}
		n = len(e.Value.(map[string]struct{}))
		return nil
	})
	return n, err
}

// --- Set algebra ---------------------------------------------------------
//
// These read multiple keys' sets and compute a result without holding
// any single key's lock for the whole operation — each getSetCopy call
// takes its own shard lock, does the copy, and releases. This means the
// result is not a perfectly atomic snapshot across all input keys (a
// concurrent write to one of the sets mid-computation could interleave),
// which is an accepted, documented tradeoff: real Redis is single
// threaded for command execution so doesn't have this issue, but a
// concurrent Go implementation locking all N keys for the whole
// operation risks deadlock ordering issues and blocks unrelated
// commands. Getting a consistent-enough snapshot per key is the
// pragmatic choice here.

// getSetCopy fetches a copy of the set at key (empty set if the key
// doesn't exist), or returns ErrWrongType if key holds a non-set value.
func (s *Store) getSetCopy(key string) (map[string]struct{}, error) {
	var out map[string]struct{}
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			out = map[string]struct{}{}
			return nil
		}
		if e.Type != TypeSet {
			return ErrWrongType
		}
		src := e.Value.(map[string]struct{})
		out = make(map[string]struct{}, len(src))
		for m := range src {
			out[m] = struct{}{}
		}
		return nil
	})
	return out, err
}

// SInter returns the intersection of the sets at the given keys: members
// present in *every* set. Empty result if any key is missing (an empty
// set intersected with anything is empty).
func (s *Store) SInter(keys ...string) ([]string, error) {
	if len(keys) == 0 {
		return []string{}, nil
	}
	result, err := s.getSetCopy(keys[0])
	if err != nil {
		return nil, err
	}
	for _, k := range keys[1:] {
		next, err := s.getSetCopy(k)
		if err != nil {
			return nil, err
		}
		for m := range result {
			if _, ok := next[m]; !ok {
				delete(result, m)
			}
		}
	}
	out := make([]string, 0, len(result))
	for m := range result {
		out = append(out, m)
	}
	return out, nil
}

// SUnion returns the union of the sets at the given keys: every member
// present in at least one set.
func (s *Store) SUnion(keys ...string) ([]string, error) {
	result := make(map[string]struct{})
	for _, k := range keys {
		set, err := s.getSetCopy(k)
		if err != nil {
			return nil, err
		}
		for m := range set {
			result[m] = struct{}{}
		}
	}
	out := make([]string, 0, len(result))
	for m := range result {
		out = append(out, m)
	}
	return out, nil
}

// SDiff returns members present in the first set but not in any of the
// subsequent sets.
func (s *Store) SDiff(keys ...string) ([]string, error) {
	if len(keys) == 0 {
		return []string{}, nil
	}
	result, err := s.getSetCopy(keys[0])
	if err != nil {
		return nil, err
	}
	for _, k := range keys[1:] {
		set, err := s.getSetCopy(k)
		if err != nil {
			return nil, err
		}
		for m := range set {
			delete(result, m)
		}
	}
	out := make([]string, 0, len(result))
	for m := range result {
		out = append(out, m)
	}
	return out, nil
}
