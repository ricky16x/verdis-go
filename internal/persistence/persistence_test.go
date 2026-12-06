package persistence

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/store"
)

func TestReplayAOFTruncatesTornTail(t *testing.T) {
	dir := t.TempDir()
	aofPath := filepath.Join(dir, "appendonly.aof")

	aof, err := OpenAOF(aofPath, SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	if err := aof.Append("SET", []string{"k1", "v1"}); err != nil {
		t.Fatal(err)
	}
	if err := aof.Append("SET", []string{"k2", "v2"}); err != nil {
		t.Fatal(err)
	}
	_ = aof.Close()

	// Append a torn/partial RESP command at the tail
	f, err := os.OpenFile(aofPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("*3\r\n$3\r\nSET\r\n$2\r\nk3\r\n$5\r\npa")
	_ = f.Close()

	s := store.New()
	disp := command.NewDispatcher()
	ctx := &command.Context{Store: s, PubSub: pubsub.NewBroker()}
	n, err := ReplayAOF(aofPath, disp, ctx)
	if err != nil {
		t.Fatalf("expected ReplayAOF to truncate torn tail, got err: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected 2 commands replayed, got %d", n)
	}
	if v, ok, _ := s.GetString("k2"); !ok || v != "v2" {
		t.Fatalf("expected k2=v2, got %q ok=%v", v, ok)
	}
}

func TestConcurrentSaveRDBAndSubSecondTTL(t *testing.T) {
	dir := t.TempDir()
	rdbPath := filepath.Join(dir, "dump.rdb")

	s := store.New()
	s.SetStringWithTTL("short", "val", time.Now().Add(200*time.Millisecond))

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := SaveRDB(rdbPath, s); err != nil {
				t.Errorf("SaveRDB failed: %v", err)
			}
		}()
	}
	wg.Wait()

	// Wait for the 200ms TTL to elapse, then load RDB — key must be expired, not extended to 1s!
	time.Sleep(250 * time.Millisecond)

	s2 := store.New()
	disp := command.NewDispatcher()
	ctx := &command.Context{Store: s2, PubSub: pubsub.NewBroker()}
	if _, err := LoadRDB(rdbPath, disp, ctx); err != nil {
		t.Fatal(err)
	}
	if s2.Exists("short") {
		t.Fatalf("expected short-TTL key to be expired after LoadRDB")
	}
}
