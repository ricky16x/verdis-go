// Package pubsub implements Redis-style Pub/Sub: clients subscribe to
// named channels, and PUBLISH delivers a message to every currently
// subscribed client.
//
// Design: each subscriber is represented by a buffered Go channel that
// the server layer (internal/server/client.go) reads from in a loop and
// forwards to the actual TCP connection as RESP messages. The Broker
// itself never touches the network — it only manages the
// channel-name -> subscriber-set mapping and delivery.
package pubsub

import (
	"sync"
)

// Message is what gets delivered to a subscriber when something is
// published to a channel they're subscribed to.
type Message struct {
	Channel string
	Payload string
}

// Subscriber is a single client's mailbox. The server layer creates one
// per connection that issues SUBSCRIBE, reads from Msgs in a loop, and
// writes each Message out as a RESP push message.
type Subscriber struct {
	id        uint64
	Msgs      chan Message
	closeOnce sync.Once
}

func (s *Subscriber) close() {
	s.closeOnce.Do(func() {
		close(s.Msgs)
	})
}

// Broker tracks which subscribers are listening on which channels.
type Broker struct {
	mu       sync.RWMutex
	channels map[string]map[uint64]*Subscriber // channel name -> subscriber id -> Subscriber
	nextID   uint64
}

func NewBroker() *Broker {
	return &Broker{channels: make(map[string]map[uint64]*Subscriber)}
}

// NewSubscriber creates a fresh Subscriber with a buffered mailbox.
// Buffer size of 64 gives a slow client some slack before publishes
// start blocking — see Publish's drop-on-full behavior below for what
// happens if a client falls too far behind.
func (b *Broker) NewSubscriber() *Subscriber {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	return &Subscriber{id: b.nextID, Msgs: make(chan Message, 64)}
}

// Subscribe adds sub to channel's subscriber set and returns the total
// number of channels sub is now subscribed to.
func (b *Broker) Subscribe(sub *Subscriber, channel string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.channels[channel] == nil {
		b.channels[channel] = make(map[uint64]*Subscriber)
	}
	b.channels[channel][sub.id] = sub
	return b.countForSubLocked(sub.id)
}

// Unsubscribe removes sub from channel's subscriber set and returns the
// remaining number of channels sub is subscribed to.
func (b *Broker) Unsubscribe(sub *Subscriber, channel string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if subs, ok := b.channels[channel]; ok {
		delete(subs, sub.id)
		if len(subs) == 0 {
			delete(b.channels, channel)
		}
	}
	return b.countForSubLocked(sub.id)
}

// UnsubscribeAll removes sub from every channel it's subscribed to and
// returns the list of channel names it was removed from.
func (b *Broker) UnsubscribeAll(sub *Subscriber) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var removed []string
	for channel, subs := range b.channels {
		if _, ok := subs[sub.id]; ok {
			delete(subs, sub.id)
			removed = append(removed, channel)
			if len(subs) == 0 {
				delete(b.channels, channel)
			}
		}
	}
	return removed
}

// RemoveSubscriber unsubscribes sub from all channels and closes its
// Msgs channel so its forwarding goroutine can exit cleanly.
func (b *Broker) RemoveSubscriber(sub *Subscriber) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for channel, subs := range b.channels {
		if _, ok := subs[sub.id]; ok {
			delete(subs, sub.id)
			if len(subs) == 0 {
				delete(b.channels, channel)
			}
		}
	}
	sub.close()
}

func (b *Broker) countForSubLocked(id uint64) int {
	count := 0
	for _, subs := range b.channels {
		if _, ok := subs[id]; ok {
			count++
		}
	}
	return count
}

// Publish delivers message to every subscriber of channel, returning how
// many subscribers received it (matching real Redis PUBLISH's return
// value).
//
// Delivery is non-blocking: if a subscriber's mailbox is full (they're
// not reading fast enough), the message is dropped for that subscriber
// rather than blocking the publisher. This is a deliberate tradeoff —
// real Redis Pub/Sub is explicitly "fire and forget, at-most-once"
// too: a slow subscriber can miss messages, and PUBLISH must never
// block waiting on a slow reader, since that would let one bad client
// stall every other client's publishes.
func (b *Broker) Publish(channel, payload string) (delivered int) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	subs, ok := b.channels[channel]
	if !ok {
		return 0
	}
	msg := Message{Channel: channel, Payload: payload}
	for _, sub := range subs {
		select {
		case sub.Msgs <- msg:
			delivered++
		default:
			// Mailbox full — drop for this subscriber rather than block.
		}
	}
	return delivered
}

// NumSubscribers returns how many subscribers are currently on channel.
// Useful for PUBSUB NUMSUB-style introspection if you add it later.
func (b *Broker) NumSubscribers(channel string) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.channels[channel])
}
