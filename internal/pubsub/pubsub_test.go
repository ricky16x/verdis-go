package pubsub

import "testing"

func TestBrokerCountsAndRemoveSubscriber(t *testing.T) {
	b := NewBroker()
	sub := b.NewSubscriber()

	if c := b.Subscribe(sub, "ch1"); c != 1 {
		t.Fatalf("expected count 1, got %d", c)
	}
	if c := b.Subscribe(sub, "ch2"); c != 2 {
		t.Fatalf("expected count 2, got %d", c)
	}
	if c := b.Unsubscribe(sub, "ch1"); c != 1 {
		t.Fatalf("expected count 1, got %d", c)
	}

	b.RemoveSubscriber(sub)
	if _, open := <-sub.Msgs; open {
		t.Fatalf("expected sub.Msgs to be closed after RemoveSubscriber")
	}
}
