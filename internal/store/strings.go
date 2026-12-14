package store

import (
	"strconv"
	"time"
)

// maxStringLen caps the size of a string built up by APPEND. It matches the
// RESP reader's bulk string limit: anything larger could be stored, but never
// read back from the AOF/RDB or sent to a replica.
const maxStringLen = 64 * 1024 * 1024

// GetString returns the string value at key. ok is false if the key
// doesn't exist/expired, or err is ErrWrongType if key holds a non-string
// value (e.g. a list created via LPUSH).
func (s *Store) GetString(key string) (val string, ok bool, err error) {
	err = s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeString {
			return ErrWrongType
		}
		val = e.Value.(string)
		ok = true
		return nil
	})
	return val, ok, err
}

// SetString sets key to val, overwriting whatever was there before
// (any type, any TTL — SET always clears an existing expiry unless the
// caller re-applies one, matching real Redis SET semantics).
func (s *Store) SetString(key, val string) {
	s.set(key, &Entry{Type: TypeString, Value: val})
}

// SetStringWithTTL atomically sets key to val with the given expiration
// time, avoiding any window where the key exists without a TTL.
func (s *Store) SetStringWithTTL(key, val string, expiresAt time.Time) {
	s.set(key, &Entry{Type: TypeString, Value: val, ExpiresAt: expiresAt})
}

// SetStringKeepTTL is like SetString but preserves any existing
// expiration instead of clearing it — used for e.g. `SET key val KEEPTTL`.
func (s *Store) SetStringKeepTTL(key, val string) {
	_ = s.mutate(key, func(cur *Entry) (*Entry, error) {
		next := &Entry{Type: TypeString, Value: val}
		if cur != nil {
			next.ExpiresAt = cur.ExpiresAt
		}
		return next, nil
	})
}

// Append appends val to the existing string at key (creating it as an
// empty string first if absent), returning the new total length.
func (s *Store) Append(key, val string) (newLen int, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur == nil {
			newLen = len(val)
			return &Entry{Type: TypeString, Value: val}, nil
		}
		if cur.Type != TypeString {
			return nil, ErrWrongType
		}
		if len(cur.Value.(string))+len(val) > maxStringLen {
			return nil, errStringTooBig
		}
		combined := cur.Value.(string) + val
		newLen = len(combined)
		cur.Value = combined
		return cur, nil
	})
	return newLen, err
}

// StrLen returns the length of the string at key, or 0 if it doesn't
// exist (matching real Redis STRLEN behavior on missing keys).
func (s *Store) StrLen(key string) (int, error) {
	var n int
	err := s.read(key, func(e *Entry) error {
		if e == nil {
			return nil
		}
		if e.Type != TypeString {
			return ErrWrongType
		}
		n = len(e.Value.(string))
		return nil
	})
	return n, err
}

// Incr atomically increments the integer value at key by delta,
// returning the new value. If key doesn't exist, it's treated as 0
// before incrementing. Fails if the existing value isn't a valid base-10
// integer, or the key holds a non-string type.
func (s *Store) Incr(key string, delta int64) (newVal int64, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		var current int64
		if cur != nil {
			if cur.Type != TypeString {
				return nil, ErrWrongType
			}
			parsed, perr := strconv.ParseInt(cur.Value.(string), 10, 64)
			if perr != nil {
				return nil, errNotAnInteger
			}
			current = parsed
		}

		// Overflow check — real Redis returns a specific error here
		// rather than silently wrapping around.
		result := current + delta
		if (delta > 0 && result < current) || (delta < 0 && result > current) {
			return nil, errIncrOverflow
		}

		newVal = result
		next := &Entry{Type: TypeString, Value: strconv.FormatInt(result, 10)}
		if cur != nil {
			next.ExpiresAt = cur.ExpiresAt // INCR preserves TTL, unlike SET
		}
		return next, nil
	})
	return newVal, err
}

// GetSet atomically sets key to val and returns the previous value
// (empty string + false if it didn't exist before).
func (s *Store) GetSet(key, val string) (oldVal string, hadOld bool, err error) {
	err = s.mutate(key, func(cur *Entry) (*Entry, error) {
		if cur != nil {
			if cur.Type != TypeString {
				return nil, ErrWrongType
			}
			oldVal = cur.Value.(string)
			hadOld = true
		}
		return &Entry{Type: TypeString, Value: val}, nil
	})
	return oldVal, hadOld, err
}
