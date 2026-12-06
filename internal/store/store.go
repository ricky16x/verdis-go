// Package store implements the core in-memory data engine: a sharded,
// concurrent key-value store supporting multiple Redis data types
// (strings, lists, hashes, sets) with per-key expiration.
//
// Sharding strategy: instead of one global mutex guarding the entire
// keyspace (which would serialize every single command), keys are hashed
// into one of N independent shards, each with its own RWMutex. Two
// commands touching different shards can proceed fully in parallel. This
// is the "fine-grained locking" design — it trades a small amount of
// complexity (hashing, per-shard locking) for much better concurrent
// throughput than a single global lock.
package store

import (
	"errors"
	"hash/fnv"
	"sync"
	"time"
)

// ErrWrongType is returned when a command is used against a key holding
// a different data type — e.g. calling LPUSH on a key set via SET.
// Mirrors real Redis's WRONGTYPE error.
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
var (
	errNotAnInteger = errors.New("value is not an integer or out of range")
	errIncrOverflow = errors.New("increment or decrement would overflow")
)

// DataType tags what kind of value an Entry holds, so type-checking
// commands (LPUSH on a string key, etc.) can fail fast with ErrWrongType.
type DataType byte

const (
	TypeString DataType = iota
	TypeList
	TypeHash
	TypeSet
)

// Entry is a single stored value plus its metadata. Value's concrete
// type depends on Type:
//
//	TypeString -> string
//	TypeList   -> *list (see lists.go)
//	TypeHash   -> map[string]string
//	TypeSet    -> map[string]struct{}
type Entry struct {
	Type      DataType
	Value     interface{}
	ExpiresAt time.Time // zero value means "no expiry"
}

func (e *Entry) hasExpired(now time.Time) bool {
	return !e.ExpiresAt.IsZero() && now.After(e.ExpiresAt)
}

// shard is one independent partition of the keyspace: its own lock, its
// own map. Commands touching keys in different shards never block each
// other.
type shard struct {
	mu   sync.RWMutex
	data map[string]*Entry
}

// numShards controls the granularity of locking. Higher = less
// contention under concurrent load, but more memory overhead and no
// benefit past roughly the number of concurrent goroutines actually
// hitting the store at once. 16 is a reasonable default for a
// single-instance server.
const numShards = 16

// Store is the top-level data engine: a fixed set of shards plus the
// shared hashing logic to route keys to the correct shard.
type Store struct {
	shards [numShards]*shard
}

// New creates an empty Store with all shards initialized.
func New() *Store {
	s := &Store{}
	for i := range s.shards {
		s.shards[i] = &shard{data: make(map[string]*Entry)}
	}
	return s
}

// shardFor deterministically routes a key to one of the store's shards
// using FNV-1a, a fast non-cryptographic hash well suited to short keys.
func (s *Store) shardFor(key string) *shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	return s.shards[h.Sum32()%numShards]
}

// getLive returns the entry for key if present and not expired. Callers
// must hold at least a read lock on the returned entry's shard.
// Lazy (passive) expiration: if the entry has expired, it's treated as
// absent here, but actual deletion happens in getLiveForWrite or the
// active expiry sweep in internal/expiry — a read-locked lookup can't
// safely mutate the map.
func (sh *shard) getLive(key string, now time.Time) (*Entry, bool) {
	e, ok := sh.data[key]
	if !ok || e.hasExpired(now) {
		return nil, false
	}
	return e, true
}

// read runs fn with a shared read lock on key's shard and the live
// Entry (or nil if absent or expired). All read operations on store
// entries must go through read so the shard RLock is held while
// inspecting or copying mutable values (maps, lists, Entry fields).
func (s *Store) read(key string, fn func(e *Entry) error) error {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	e, ok := sh.getLive(key, time.Now())
	if !ok {
		return fn(nil)
	}
	return fn(e)
}

// set installs an entry for key, replacing whatever was there before
// (including its type). Used internally by type-specific Set-style ops.
func (s *Store) set(key string, entry *Entry) {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	sh.data[key] = entry
}

// mutate runs fn with exclusive access to key's current entry (nil if
// absent or expired), and stores whatever fn returns. This is the core
// primitive type-specific command files build on: it guarantees the
// read-modify-write is atomic with respect to other operations on the
// same key, without holding the lock for longer than necessary.
//
// If fn returns (nil, err), the key is left untouched (used for
// operations that fail, e.g. wrong type).
// If fn returns (nil, nil) with ok=false the key is deleted.
func (s *Store) mutate(key string, fn func(cur *Entry) (next *Entry, err error)) error {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	cur, ok := sh.getLive(key, time.Now())
	if !ok {
		cur = nil
	}

	next, err := fn(cur)
	if err != nil {
		return err
	}
	if next == nil {
		delete(sh.data, key)
		return nil
	}
	sh.data[key] = next
	return nil
}

// Delete removes key. Returns true if it existed (and wasn't already
// expired).
func (s *Store) Delete(key string) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	_, ok := sh.getLive(key, time.Now())
	if ok {
		delete(sh.data, key)
	}
	return ok
}

// Exists reports whether key is present and not expired.
func (s *Store) Exists(key string) bool {
	var exists bool
	_ = s.read(key, func(e *Entry) error {
		exists = e != nil
		return nil
	})
	return exists
}

// Flush removes all keys from every shard.
func (s *Store) Flush() {
	for _, sh := range s.shards {
		sh.mu.Lock()
		sh.data = make(map[string]*Entry)
		sh.mu.Unlock()
	}
}

// EntrySnapshot is a race-free, point-in-time copy of a single live
// key's value and expiration metadata, used by RDB snapshotting.
type EntrySnapshot struct {
	Key       string
	Type      DataType
	StrVal    string
	ListVal   []string
	HashVal   map[string]string
	SetVal    []string
	ExpiresAt time.Time
}

// Snapshot returns a race-free copy of all live entries across all
// shards. Each shard is read-locked only long enough to copy its live
// entries.
func (s *Store) Snapshot() []EntrySnapshot {
	now := time.Now()
	var out []EntrySnapshot
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, e := range sh.data {
			if e.hasExpired(now) {
				continue
			}
			snap := EntrySnapshot{
				Key:       k,
				Type:      e.Type,
				ExpiresAt: e.ExpiresAt,
			}
			switch e.Type {
			case TypeString:
				snap.StrVal = e.Value.(string)
			case TypeList:
				snap.ListVal = e.Value.(*list).toSlice()
			case TypeHash:
				src := e.Value.(map[string]string)
				cp := make(map[string]string, len(src))
				for fk, fv := range src {
					cp[fk] = fv
				}
				snap.HashVal = cp
			case TypeSet:
				src := e.Value.(map[string]struct{})
				cp := make([]string, 0, len(src))
				for m := range src {
					cp = append(cp, m)
				}
				snap.SetVal = cp
			}
			out = append(out, snap)
		}
		sh.mu.RUnlock()
	}
	return out
}

// Keys returns a snapshot of all live (non-expired) keys in the store.
// This is O(n) and locks every shard briefly in turn — fine for
// debugging/admin use, but real Redis also warns KEYS shouldn't be used
// on a large production dataset for this exact reason.
func (s *Store) Keys() []string {
	now := time.Now()
	var out []string
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, e := range sh.data {
			if !e.hasExpired(now) {
				out = append(out, k)
			}
		}
		sh.mu.RUnlock()
	}
	return out
}

// Len returns the total number of live keys across all shards.
func (s *Store) Len() int {
	now := time.Now()
	total := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		for _, e := range sh.data {
			if !e.hasExpired(now) {
				total++
			}
		}
		sh.mu.RUnlock()
	}
	return total
}

// --- Expiry-related methods (used by internal/expiry and command/key_cmds) ---

// SetTTL sets key's expiration time. Returns false if the key doesn't
// exist.
func (s *Store) SetTTL(key string, at time.Time) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.getLive(key, time.Now())
	if !ok {
		return false
	}
	e.ExpiresAt = at
	return true
}

// Persist removes key's expiration, making it live forever. Returns true
// if the key existed and had a TTL that was removed.
func (s *Store) Persist(key string) bool {
	sh := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.getLive(key, time.Now())
	if !ok || e.ExpiresAt.IsZero() {
		return false
	}
	e.ExpiresAt = time.Time{}
	return true
}

// TTL returns the remaining time to live for key. The bool is false if
// the key doesn't exist; a zero duration with ok=true and hasTTL=false
// means the key exists but has no expiry set.
func (s *Store) TTL(key string) (ttl time.Duration, hasTTL bool, exists bool) {
	sh := s.shardFor(key)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	e, ok := sh.getLive(key, time.Now())
	if !ok {
		return 0, false, false
	}
	if e.ExpiresAt.IsZero() {
		return 0, false, true
	}
	return time.Until(e.ExpiresAt), true, true
}

// ForEachShard exposes shard iteration for the active expiry sweeper
// (internal/expiry), which needs to periodically scan for expired keys
// rather than waiting for a lazy lookup to find them. Each shard is
// locked exclusively for the duration of fn.
func (s *Store) ForEachShard(fn func(data map[string]*Entry, now time.Time)) {
	now := time.Now()
	for _, sh := range s.shards {
		sh.mu.Lock()
		fn(sh.data, now)
		sh.mu.Unlock()
	}
}
