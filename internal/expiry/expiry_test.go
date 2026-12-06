package expiry

import (
	"sync"
	"testing"
	"time"

	"verdis-go/internal/store"
)

func TestSweeperZeroIntervalAndOnExpire(t *testing.T) {
	s := store.New()
	swZero := NewSweeper(s, 0)
	swZero.Start()
	swZero.Stop()

	var mu sync.Mutex
	var expired []string
	s.SetStringWithTTL("gone", "1", time.Now().Add(20*time.Millisecond))
	sw := NewSweeper(s, 20*time.Millisecond)
	sw.SetOnExpire(func(key string) {
		mu.Lock()
		expired = append(expired, key)
		mu.Unlock()
	})
	sw.Start()
	defer sw.Stop()

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(expired)
		mu.Unlock()
		if n > 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected onExpire to be called for expired key")
}
