package store

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentReadsAndWrites(t *testing.T) {
	s := New()
	var wg sync.WaitGroup

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_, _ = s.HSet("h", map[string]string{fmt.Sprintf("f%d", i%20): fmt.Sprintf("v%d", i)})
				_, _ = s.SAdd("set1", fmt.Sprintf("m%d", i%20))
				_, _ = s.LPush("list1", fmt.Sprintf("item%d", i))
				s.SetStringWithTTL("str1", fmt.Sprintf("val%d", i), time.Now().Add(time.Minute))
			}
		}(w)
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				_, _ = s.HGetAll("h")
				_, _ = s.HKeys("h")
				_, _ = s.HVals("h")
				_, _ = s.SMembers("set1")
				_, _ = s.SInter("set1")
				_, _ = s.LRange("list1", 0, -1)
				_, _, _ = s.LIndex("list1", 0)
				_, _, _ = s.GetString("str1")
				_ = s.Snapshot()
			}
		}()
	}

	wg.Wait()
}

func TestSetStringWithTTLAndFlush(t *testing.T) {
	s := New()
	s.SetStringWithTTL("k", "v", time.Now().Add(10*time.Second))
	ttl, hasTTL, exists := s.TTL("k")
	if !exists || !hasTTL || ttl <= 0 {
		t.Fatalf("expected live key with TTL, got exists=%v hasTTL=%v ttl=%v", exists, hasTTL, ttl)
	}
	s.Flush()
	if s.Len() != 0 {
		t.Fatalf("expected empty store after Flush, got %d", s.Len())
	}
}

// The TTL index must agree with the data whichever way a TTL is set or lost.
func TestVolatileIndexMatchesData(t *testing.T) {
	s := New()
	soon := time.Now().Add(time.Hour)
	ops := []func(k string){
		func(k string) { s.SetStringWithTTL(k, "1", soon) },
		func(k string) { s.SetTTL(k, soon) },
		func(k string) { s.SetTTL(k, time.Now().Add(-time.Second)) },
		func(k string) { s.SetString(k, "1") },
		func(k string) { s.SetStringKeepTTL(k, "2") },
		func(k string) { _, _ = s.Incr(k, 1) },
		func(k string) { _, _, _ = s.GetSet(k, "3") },
		func(k string) { s.Persist(k) },
		func(k string) { s.Delete(k) },
		func(k string) { s.RemoveIfExpired(k) },
		func(k string) { _, _ = s.RPush(k, "a") },
		func(k string) { _, _ = s.LPop(k, 9) },
	}
	for i := 0; i < 20000; i++ {
		ops[(i*7919+i/13)%len(ops)](fmt.Sprint("k", i%37))
		for _, sh := range s.shards {
			want := 0
			for k, e := range sh.data {
				if !e.ExpiresAt.IsZero() {
					want++
					if _, ok := sh.volatile[k]; !ok {
						t.Fatalf("step %d: %s has a TTL but isn't indexed", i, k)
					}
				}
			}
			if want != len(sh.volatile) {
				t.Fatalf("step %d: %d keys with a TTL, %d indexed", i, want, len(sh.volatile))
			}
		}
	}
}
