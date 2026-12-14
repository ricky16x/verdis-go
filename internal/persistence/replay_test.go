package persistence

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/store"
)

func newCtx() *command.Context {
	return &command.Context{Store: store.New(), PubSub: pubsub.NewBroker()}
}

func writeAOF(t *testing.T, cmds ...[]string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	aof, err := OpenAOF(path, SyncNever)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cmds {
		if err := aof.Append(c[0], c[1:]); err != nil {
			t.Fatal(err)
		}
	}
	if err := aof.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// A TTL that elapsed between the crash and the restart must not change how
// the commands logged after it are applied.
func TestReplayIgnoresElapsedTTLs(t *testing.T) {
	past := strconv.FormatInt(time.Now().Add(-time.Minute).UnixMilli(), 10)
	future := strconv.FormatInt(time.Now().Add(time.Hour).UnixMilli(), 10)
	path := writeAOF(t,
		[]string{"SET", "persisted", "v", "PXAT", past},
		[]string{"PERSIST", "persisted"},
		[]string{"SET", "extended", "v"},
		[]string{"PEXPIREAT", "extended", past},
		[]string{"PEXPIREAT", "extended", future},
		[]string{"RPUSH", "expired", "a"},
		[]string{"PEXPIREAT", "expired", past},
		[]string{"RPUSH", "expired", "b"},
	)
	ctx := newCtx()
	if _, err := ReplayAOF(path, command.NewDispatcher(), ctx); err != nil {
		t.Fatal(err)
	}
	if !ctx.Store.Exists("persisted") || !ctx.Store.Exists("extended") {
		t.Fatal("live key lost during replay")
	}
	if ctx.Store.Exists("expired") {
		t.Fatal("expired key came back without its TTL")
	}
	if ctx.Store.PassiveExpiry() {
		t.Fatal("passive expiry left enabled after replay")
	}
}

func TestReplayRefusesMidFileCorruption(t *testing.T) {
	path := writeAOF(t, []string{"SET", "a", "1"})
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString("*2\r\n$X\r\nDEL\r\n$1\r\na\r\n*3\r\n$3\r\nSET\r\n$1\r\nb\r\n$1\r\n2\r\n")
	_ = f.Close()
	before, _ := os.ReadFile(path)

	if _, err := ReplayAOF(path, command.NewDispatcher(), newCtx()); err == nil {
		t.Fatal("expected an error for a corrupt AOF")
	}
	if after, _ := os.ReadFile(path); string(after) != string(before) {
		t.Fatal("corrupt AOF was modified")
	}
}

func TestRewrittenAOFReplacesLoadedRDB(t *testing.T) {
	path := writeAOF(t)
	aof, err := OpenAOF(path, SyncNever)
	if err != nil {
		t.Fatal(err)
	}
	src := store.New()
	_, _ = src.RPush("l", "a", "b")
	if err := aof.RewriteFromStore(src); err != nil {
		t.Fatal(err)
	}
	if err := aof.Append("RPUSH", []string{"l", "c"}); err != nil {
		t.Fatal(err)
	}
	_ = aof.Close()

	ctx := newCtx() // as if an older RDB had been loaded first
	_, _ = ctx.Store.RPush("l", "a", "b")
	ctx.Store.SetString("stale", "1")
	if _, err := ReplayAOF(path, command.NewDispatcher(), ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := ctx.Store.LRange("l", 0, -1); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("got %v, want [a b c]", got)
	}
	if ctx.Store.Exists("stale") {
		t.Fatal("stale key survived")
	}
}

func TestRDBRoundTripsCollectionsBeyondArrayLimit(t *testing.T) {
	const n = 1024*1024 + 10
	items := make([]string, n)
	for i := range items {
		items[i] = strconv.Itoa(i)
	}
	src := store.New()
	_, _ = src.RPush("l", items...)
	path := filepath.Join(t.TempDir(), "dump.rdb")
	if err := SaveRDB(path, src); err != nil {
		t.Fatal(err)
	}
	ctx := newCtx()
	if _, err := LoadRDB(path, command.NewDispatcher(), ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := ctx.Store.LLen("l"); got != n {
		t.Fatalf("got %d elements, want %d", got, n)
	}
	if v, _, _ := ctx.Store.LIndex("l", -1); v != items[n-1] {
		t.Fatalf("order not preserved: last = %q", v)
	}
}
