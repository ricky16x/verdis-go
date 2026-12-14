package command

import (
	"testing"

	"verdis-go/internal/pubsub"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

func TestSurplusArgumentsRejectedExceptOnReplay(t *testing.T) {
	d := NewDispatcher()
	ctx := &Context{Store: store.New(), PubSub: pubsub.NewBroker()}
	for _, argv := range [][]string{
		{"INCR", "k", "5"}, {"GET", "k", "x"}, {"EXPIRE", "k", "10", "NX"}, {"LPOP", "k", "1", "2"},
	} {
		if r := d.Dispatch(ctx, argv); r.Type != resp.Error {
			t.Errorf("%v: expected an error, got %+v", argv, r)
		}
	}
	if ctx.Store.Exists("k") {
		t.Fatal("rejected command modified the store")
	}
	for _, argv := range [][]string{
		{"DEL", "a", "b", "c"}, {"SADD", "s", "a", "b", "c"}, {"HSET", "h", "a", "1", "b", "2"}, {"LPOP", "l", "2"},
	} {
		if r := d.Dispatch(ctx, argv); r.Type == resp.Error {
			t.Errorf("%v: unexpected error %s", argv, r.Str)
		}
	}

	ctx.Replaying = true
	if r := d.Dispatch(ctx, []string{"INCR", "k", "5"}); r.Num != 1 {
		t.Fatalf("old log entry not replayed: %+v", r)
	}
}
