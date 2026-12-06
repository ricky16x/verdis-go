package command

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"verdis-go/internal/pubsub"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

func TestSetOptionsAndValidation(t *testing.T) {
	d := NewDispatcher()
	s := store.New()
	var propCmds []string
	ctx := &Context{
		Store:  s,
		PubSub: pubsub.NewBroker(),
		Propagate: func(name string, args []string) {
			propCmds = append(propCmds, name+" "+strings.Join(args, " "))
		},
	}

	// Case-insensitive ex
	if r := d.Dispatch(ctx, []string{"set", "k1", "v1", "ex", "10"}); r.Type == resp.Error {
		t.Fatalf("expected lowercase ex to succeed, got %s", r.Str)
	}
	if len(propCmds) != 1 || !strings.Contains(propCmds[0], "PXAT") {
		t.Fatalf("expected SET EX to propagate as PXAT, got %v", propCmds)
	}

	// TTL rounding: EXPIRE 10 followed immediately by TTL should return 10
	if r := d.Dispatch(ctx, []string{"TTL", "k1"}); r.Num != 10 {
		t.Fatalf("expected TTL 10, got %d", r.Num)
	}

	// Invalid EX values
	for _, bad := range [][]string{
		{"SET", "k", "v", "EX", "0"},
		{"SET", "k", "v", "EX", "-5"},
		{"SET", "k", "v", "EX", "999999999999999999"},
		{"SET", "k", "v", "EX", "10", "KEEPTTL"},
		{"EXPIRE", "k1", "999999999999999999"},
	} {
		if r := d.Dispatch(ctx, bad); r.Type != resp.Error {
			t.Fatalf("expected error for %v, got %+v", bad, r)
		}
	}

	// Unknown command doesn't echo input
	r := d.Dispatch(ctx, []string{"EVILCMD\r\nINJECT"})
	if r.Type != resp.Error || strings.Contains(r.Str, "EVILCMD") {
		t.Fatalf("unexpected unknown command error: %q", r.Str)
	}
}

func TestKeysGlobMatching(t *testing.T) {
	d := NewDispatcher()
	s := store.New()
	ctx := &Context{Store: s, PubSub: pubsub.NewBroker()}
	for _, k := range []string{"user:1", "user:2", "user:10", "order:1"} {
		d.Dispatch(ctx, []string{"SET", k, "x"})
	}

	r := d.Dispatch(ctx, []string{"KEYS", "user:?"})
	if len(r.Elems) != 2 {
		t.Fatalf("expected 2 matches for user:?, got %d", len(r.Elems))
	}
	r = d.Dispatch(ctx, []string{"KEYS", "order:*"})
	if len(r.Elems) != 1 || r.Elems[0].Str != "order:1" {
		t.Fatalf("expected order:1, got %+v", r.Elems)
	}
}

func TestWriteApplyOrderMatchesPropagateOrder(t *testing.T) {
	d := NewDispatcher()
	s := store.New()
	var mu sync.Mutex
	var lastProp string
	propFn := func(name string, args []string) {
		mu.Lock()
		lastProp = args[1]
		mu.Unlock()
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := &Context{Store: s, PubSub: pubsub.NewBroker(), Propagate: propFn}
			for i := 0; i < 100; i++ {
				d.Dispatch(ctx, []string{"SET", "shared", fmt.Sprintf("%d-%d", id, i)})
			}
		}(g)
	}
	wg.Wait()

	val, ok, err := s.GetString("shared")
	if err != nil || !ok {
		t.Fatalf("unexpected GetString: ok=%v err=%v", ok, err)
	}
	if val != lastProp {
		t.Fatalf("store value %q != last propagated value %q", val, lastProp)
	}
}
