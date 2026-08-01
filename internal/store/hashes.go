package store

// Hash values are stored as a plain map[string]string. Unlike lists,
// there's no need for a custom structure here — Go's map already gives
// O(1) field access, which is all HSET/HGET/HDEL need.

// HSet sets one or more field-value pairs on the hash at key, creating
// the hash if it doesn't exist. Returns the number of fields that were
// newly created (not updated) — matching real Redis HSET's return value.
func (s *Store) HSet(key string, fields map[string]string) (created int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		var h map[string]string
		if cur == nil {
			h = make(map[string]string, len(fields))
		} else {
			if cur.Type != TypeHash {
				return nil, ErrWrongType
			}
			h = cur.Value.(map[string]string)
		}
		for f, v := range fields {
			if _, exists := h[f]; !exists {
				created++
			}
			h[f] = v
		}
		if cur == nil {
			return &Entry{Type: TypeHash, Value: h}, nil
		}
		return cur, nil
	})
	return created, err
}

// HGet returns the value of field in the hash at key.
func (s *Store) HGet(key, field string) (val string, ok bool, err error) {
	e, exists := s.Get(key)
	if !exists {
		return "", false, nil
	}
	if e.Type != TypeHash {
		return "", false, ErrWrongType
	}
	h := e.Value.(map[string]string)
	v, ok := h[field]
	return v, ok, nil
}

// HDel removes one or more fields from the hash at key, returning how
// many were actually present and removed. If the hash becomes empty,
// the key is deleted entirely (same "no empty containers left behind"
// rule as lists).
func (s *Store) HDel(key string, fields ...string) (removed int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur == nil {
			return nil, nil
		}
		if cur.Type != TypeHash {
			return nil, ErrWrongType
		}
		h := cur.Value.(map[string]string)
		for _, f := range fields {
			if _, ok := h[f]; ok {
				delete(h, f)
				removed++
			}
		}
		if len(h) == 0 {
			return nil, nil
		}
		return cur, nil
	})
	return removed, err
}

// HGetAll returns a copy of every field-value pair in the hash at key.
// Returns nil if the key doesn't exist.
func (s *Store) HGetAll(key string) (map[string]string, error) {
	e, exists := s.Get(key)
	if !exists {
		return nil, nil
	}
	if e.Type != TypeHash {
		return nil, ErrWrongType
	}
	h := e.Value.(map[string]string)
	// Return a copy, not the live map — callers (command layer) must not
	// be able to mutate the store's internal state without going through
	// mutate() and its locking.
	out := make(map[string]string, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out, nil
}

// HLen returns the number of fields in the hash at key, or 0 if it
// doesn't exist.
func (s *Store) HLen(key string) (int, error) {
	e, exists := s.Get(key)
	if !exists {
		return 0, nil
	}
	if e.Type != TypeHash {
		return 0, ErrWrongType
	}
	return len(e.Value.(map[string]string)), nil
}

// HExists reports whether field exists in the hash at key.
func (s *Store) HExists(key, field string) (bool, error) {
	e, exists := s.Get(key)
	if !exists {
		return false, nil
	}
	if e.Type != TypeHash {
		return false, ErrWrongType
	}
	_, ok := e.Value.(map[string]string)[field]
	return ok, nil
}

// HKeys returns all field names in the hash at key.
func (s *Store) HKeys(key string) ([]string, error) {
	e, exists := s.Get(key)
	if !exists {
		return nil, nil
	}
	if e.Type != TypeHash {
		return nil, ErrWrongType
	}
	h := e.Value.(map[string]string)
	out := make([]string, 0, len(h))
	for f := range h {
		out = append(out, f)
	}
	return out, nil
}

// HVals returns all values in the hash at key (no guaranteed order,
// matching Go map iteration and real Redis's hash field ordering, which
// is also not guaranteed).
func (s *Store) HVals(key string) ([]string, error) {
	e, exists := s.Get(key)
	if !exists {
		return nil, nil
	}
	if e.Type != TypeHash {
		return nil, ErrWrongType
	}
	h := e.Value.(map[string]string)
	out := make([]string, 0, len(h))
	for _, v := range h {
		out = append(out, v)
	}
	return out, nil
}
