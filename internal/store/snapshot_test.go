package store

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func fillStore(s *Store, n int) {
	for i := 0; i < n; i++ {
		k := fmt.Sprint(i)
		s.SetString("s"+k, "old")
		_, _ = s.RPush("l"+k, "a", "b")
		_, _ = s.HSet("h"+k, map[string]string{"f": "old"})
		_, _ = s.SAdd("z"+k, "old")
	}
}

func asMap(t *testing.T, entries []EntrySnapshot) map[string]EntrySnapshot {
	t.Helper()
	out := map[string]EntrySnapshot{}
	for _, e := range entries {
		if _, dup := out[e.Key]; dup {
			t.Fatalf("key %q emitted twice", e.Key)
		}
		out[e.Key] = e
	}
	return out
}

func immediately(fn func()) { fn() }

// However the data is changed while it streams, a snapshot must show exactly
// what was there when it began.
func TestSnapshotIsPointInTimeDespiteWrites(t *testing.T) {
	const n = 2000
	for name, change := range map[string]func(s *Store, round int){
		"modify": func(s *Store, round int) {
			for i := round; i < n; i += 7 {
				k := fmt.Sprint(i)
				s.SetString("s"+k, "new")
				_, _ = s.Append("s"+k, "er")
				_, _ = s.LPop("l"+k, 1)
				_, _ = s.HSet("h"+k, map[string]string{"f": "new", "g": "1"})
				_, _ = s.SRem("z"+k, "old")
				_, _ = s.SAdd("z"+k, "new")
				s.SetTTL("l"+k, time.Now().Add(time.Hour))
			}
		},
		"delete and recreate": func(s *Store, round int) {
			for i := round; i < n; i += 5 {
				k := fmt.Sprint(i)
				s.Delete("l" + k)
				s.SetString("l"+k, "different type")
				s.Delete("h" + k)
				s.SetString(fmt.Sprintf("added%d-%d", round, i), "x")
			}
		},
		"flush": func(s *Store, round int) {
			if round == 1 {
				s.Flush()
			}
			s.SetString("s1", "after flush")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := New()
			fillStore(s, n)
			want := asMap(t, s.Snapshot())
			var got []EntrySnapshot
			round := 0
			err := s.StreamSnapshot(immediately, nil, func(batch []EntrySnapshot) error {
				got = append(got, batch...)
				round++
				if round < 20 {
					change(s, round)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(asMap(t, got), want) {
				t.Fatalf("snapshot of %d keys doesn't match the %d at its start", len(got), len(want))
			}
		})
	}
}

func TestFailedSnapshotLeavesStoreUsable(t *testing.T) {
	s := New()
	fillStore(s, 500)
	boom := errors.New("boom")
	if err := s.StreamSnapshot(immediately, nil, func([]EntrySnapshot) error { return boom }); err != boom {
		t.Fatalf("got %v", err)
	}
	s.SetString("s1", "new")
	for _, sh := range s.shards {
		if sh.snap.active || sh.snap.preserved != nil {
			t.Fatal("snapshot state left behind")
		}
	}
	if got := len(asMap(t, s.Snapshot())); got != 2000 {
		t.Fatalf("got %d keys, want 2000", got)
	}
}
