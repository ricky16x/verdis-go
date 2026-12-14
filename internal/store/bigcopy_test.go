package store

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"
)

func canonical(entries []EntrySnapshot) map[string]EntrySnapshot {
	out := map[string]EntrySnapshot{}
	for _, e := range entries {
		sort.Strings(e.SetVal)
		out[e.Key] = e
	}
	return out
}

// Random changes to collections big enough to be copied in parts, made
// between the parts, must not show up in the snapshot.
func TestBigCollectionsArePointInTimeDespiteWrites(t *testing.T) {
	const n = 5000
	for seed := int64(0); seed < 60; seed++ {
		rng := rand.New(rand.NewSource(seed))
		s := New()
		for k := 0; k < 3; k++ {
			var items []string
			fields := map[string]string{}
			for i := 0; i < n; i++ {
				items = append(items, fmt.Sprint(i))
				fields[fmt.Sprint(i)] = "old"
			}
			_, _ = s.RPush(fmt.Sprint("l", k), items...)
			_, _ = s.SAdd(fmt.Sprint("z", k), items...)
			_, _ = s.HSet(fmt.Sprint("h", k), fields)
		}
		s.SetTTL("l0", time.Now().Add(time.Hour))
		s.SetTTL("h0", time.Now().Add(time.Hour))
		want := canonical(s.Snapshot())

		change := func() {
			k := fmt.Sprint(rng.Intn(3))
			f := fmt.Sprint(rng.Intn(n + 500))
			switch rng.Intn(14) {
			case 0, 1:
				_, _ = s.LPop("l"+k, rng.Intn(400))
			case 2, 3:
				_, _ = s.RPop("l"+k, rng.Intn(400))
			case 4:
				_, _ = s.LPush("l"+k, "new", "new")
			case 5:
				_, _ = s.RPush("l"+k, "new", "new")
			case 6, 7:
				_, _ = s.HSet("h"+k, map[string]string{f: "new"})
			case 8:
				_, _ = s.HDel("h"+k, f)
			case 9:
				_, _ = s.SAdd("z"+k, f)
			case 10, 11:
				_, _ = s.SRem("z"+k, f)
			case 12:
				s.Persist("l" + k)
				s.SetTTL("z"+k, time.Now().Add(time.Minute))
			case 13:
				if rng.Intn(20) == 0 {
					key := string("lhz"[rng.Intn(3)]) + k
					s.Delete(key)
					s.SetString(key, "replaced")
				}
			}
		}

		var parts []EntrySnapshot
		largest := 0
		err := s.StreamSnapshot(immediately, nil, func(batch []EntrySnapshot) error {
			for _, e := range batch {
				largest = max(largest, len(e.ListVal))
			}
			parts = append(parts, batch...)
			for i := 0; i < 25; i++ {
				change()
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := canonical(merge(parts)); !reflect.DeepEqual(got, want) {
			for k := range want {
				if !reflect.DeepEqual(got[k], want[k]) {
					t.Errorf("seed %d: %s differs (%d/%d/%d elements)", seed, k, len(got[k].ListVal), len(got[k].HashVal), len(got[k].SetVal))
				}
			}
			t.FailNow()
		}
		for _, sh := range s.shards {
			for k, e := range sh.data {
				if e.copying != nil {
					t.Fatalf("%s still marked as being copied", k)
				}
			}
		}
	}
}
