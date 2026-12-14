package persistence

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/store"
)

// INCR and RPUSH aren't idempotent, so a command that is dropped or applied
// twice around the snapshot shows up as a wrong value.
func TestRewriteUnderConcurrentWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	aof, err := OpenAOF(path, SyncNever)
	if err != nil {
		t.Fatal(err)
	}
	s := store.New()
	d := command.NewDispatcher()
	propagate := func(name string, args []string) {
		if err := aof.Append(name, args); err != nil {
			t.Error(err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := &command.Context{Store: s, PubSub: pubsub.NewBroker(), Propagate: propagate}
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				d.Dispatch(ctx, []string{"INCR", "n" + strconv.Itoa(i%50)})
				d.Dispatch(ctx, []string{"RPUSH", "l" + strconv.Itoa(g), strconv.Itoa(i)})
				d.Dispatch(ctx, []string{"LPOP", "l" + strconv.Itoa((g+1)%4)})
			}
		}()
	}
	for i := 0; i < 10; i++ {
		time.Sleep(10 * time.Millisecond)
		if err := aof.Rewrite(s, d.WithWriteLock); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	_ = aof.Close()

	ctx := newCtx()
	if _, err := ReplayAOF(path, command.NewDispatcher(), ctx); err != nil {
		t.Fatal(err)
	}
	if got, want := contents(ctx.Store), contents(s); !reflect.DeepEqual(got, want) {
		t.Fatal("replayed data differs from the live store")
	}
	if left, _ := filepath.Glob(path + ".*"); len(left) != 0 {
		t.Fatalf("temp files left behind: %v", left)
	}
}

func contents(s *store.Store) map[string]string {
	out := map[string]string{}
	for _, e := range s.Snapshot() {
		out[e.Key] = fmt.Sprint(e.StrVal, e.ListVal)
	}
	return out
}

func TestAutomaticAndRequestedRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	aof, err := OpenAOF(path, SyncNever)
	if err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	s := store.New()
	s.SetString("k", "v")
	fill := func() {
		for i := 0; i < 1000; i++ {
			if err := aof.Append("SET", []string{"k", "v"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	waitSmall := func(what string) {
		t.Helper()
		for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			if aof.Size() < 200 {
				return
			}
		}
		t.Fatalf("%s rewrite did not happen, size %d", what, aof.Size())
	}

	fill()
	d := command.NewDispatcher()
	aof.StartRewriter(s, d.WithWriteLock, 100, 10_000)
	waitSmall("automatic")
	if aof.needsRewrite(100, 10_000) {
		t.Fatal("still wants a rewrite right after one")
	}

	// The swap is visible slightly before the rewriter reports itself idle.
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		err := aof.RequestRewrite()
		if err == nil {
			break
		}
		if err != ErrRewriteInProgress || time.Now().After(end) {
			t.Fatal(err)
		}
	}
}

// After a failed append the log must stay readable, and the next rewrite
// must restore what was lost.
func TestFailedAppendIsRepairedByRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	aof, err := OpenAOF(path, SyncNever)
	if err != nil {
		t.Fatal(err)
	}
	defer aof.Close()
	s := store.New()

	s.SetString("a", "1")
	good := aof.file
	aof.file, _ = os.Open(path) // read-only: writes fail
	if err := aof.Append("SET", []string{"a", "1"}); err == nil {
		t.Fatal("expected the append to fail")
	}
	_ = aof.file.Close()
	aof.file = good
	s.SetString("b", "2")
	if err := aof.Append("SET", []string{"b", "2"}); err != nil {
		t.Fatalf("appends never recovered: %v", err)
	}
	if !aof.needsRewrite(100, 1<<30) {
		t.Fatal("gap in the log should trigger a rewrite")
	}
	if err := aof.RewriteFromStore(s); err != nil {
		t.Fatal(err)
	}
	ctx := newCtx()
	if _, err := ReplayAOF(path, command.NewDispatcher(), ctx); err != nil {
		t.Fatal(err)
	}
	if ctx.Store.Len() != 2 || aof.needsRewrite(100, 1<<30) {
		t.Fatal("rewrite did not repair the log")
	}
}
