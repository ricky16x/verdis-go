package persistence

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"verdis-go/internal/store"
)

func openAlways(t *testing.T) *AOF {
	t.Helper()
	aof, err := OpenAOF(filepath.Join(t.TempDir(), "appendonly.aof"), SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = aof.Close() })
	return aof
}

// Commit may only return once an fsync that began after the caller's append
// has finished, and concurrent callers should share fsyncs.
func TestCommitIsDurableAndShared(t *testing.T) {
	aof := openAlways(t)
	var syncs, durable atomic.Int64
	aof.fsync = func(f *os.File) error {
		info, err := f.Stat() // what is in the file before the sync starts
		time.Sleep(2 * time.Millisecond)
		syncs.Add(1)
		durable.Store(info.Size())
		return err
	}
	const clients, each = 20, 20
	var wg sync.WaitGroup
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if err := aof.Append("INCR", []string{"k"}); err != nil {
					t.Error(err)
				}
				end := aof.Size() // at or past our own command
				own := end - int64(clients)*int64(len("*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n"))
				if err := aof.Commit(); err != nil {
					t.Error(err)
				}
				if durable.Load() < own {
					t.Error("Commit returned before the write was synced")
				}
			}
		}()
	}
	wg.Wait()
	if durable.Load() != aof.Size() {
		t.Errorf("%d bytes synced of %d", durable.Load(), aof.Size())
	}
	if n := syncs.Load(); n > clients*each/4 {
		t.Errorf("%d fsyncs for %d writes: not shared", n, clients*each)
	}
}

func TestFailedSyncIsReportedUntilRewritten(t *testing.T) {
	aof := openAlways(t)
	s := store.New()
	s.SetString("k", "v")
	aof.fsync = func(*os.File) error { return errors.New("disk error") }
	_ = aof.Append("SET", []string{"k", "v"})
	if aof.Commit() == nil {
		t.Fatal("failed fsync not reported")
	}
	aof.fsync = (*os.File).Sync
	if aof.Commit() == nil {
		t.Fatal("a later fsync can't vouch for data from a failed one")
	}
	if !aof.needsRewrite(0, 1<<30) {
		t.Fatal("expected a repair rewrite, even with automatic rewrites off")
	}
	if err := aof.RewriteFromStore(s); err != nil {
		t.Fatal(err)
	}
	if err := aof.Commit(); err != nil {
		t.Fatalf("still failing after the rewrite: %v", err)
	}
}

func TestCommitDuringRewrites(t *testing.T) {
	aof := openAlways(t)
	s := store.New()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for c := 0; c < 4; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := aof.Append("INCR", []string{"k"}); err != nil {
					t.Error(err)
				}
				if err := aof.Commit(); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	for i := 0; i < 10; i++ {
		if err := aof.RewriteFromStore(s); err != nil {
			t.Error(err)
		}
	}
	close(stop)
	wg.Wait()
}
