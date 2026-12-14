package command

import (
	"fmt"
	"testing"
	"time"

	"verdis-go/internal/pubsub"
	"verdis-go/internal/store"
)

// A write that lands on an expired key must log the key's removal first, so
// a replica or AOF replay starts from the same empty key.
func TestWriteOnExpiredKeyPropagatesDelFirst(t *testing.T) {
	s := store.New()
	var log []string
	propagate := func(name string, args []string) { log = append(log, fmt.Sprint(name, args)) }
	s.SetOnExpire(func(key string) { propagate("DEL", []string{key}) })
	s.SetStringWithTTL("k", "old", time.Now().Add(-time.Second))

	ctx := &Context{Store: s, PubSub: pubsub.NewBroker(), Propagate: propagate}
	NewDispatcher().Dispatch(ctx, []string{"APPEND", "k", "new"})

	if got := fmt.Sprint(log); got != "[DEL[k] APPEND[k new]]" {
		t.Fatalf("propagated %s", got)
	}
	if v, _, _ := s.GetString("k"); v != "new" {
		t.Fatalf("got %q, want new", v)
	}
}
