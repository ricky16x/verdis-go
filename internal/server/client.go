package server

import (
	"io"
	"log"
	"net"
	"strconv"
	"strings"

	"verdis-go/internal/command"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/replication"
	"verdis-go/internal/resp"
)

// client represents one connected TCP client for the lifetime of that
// connection. A single client can be exactly one of three things over
// its lifetime, decided by the first special command it sends (if any):
//   - a normal command client (the common case)
//   - a Pub/Sub subscriber (after SUBSCRIBE)
//   - a replica (after PSYNC)
//
// Once a connection becomes a subscriber or a replica, it stays that way
// for the rest of its life — this mirrors real Redis connection
// semantics.
type client struct {
	conn   net.Conn
	reader *resp.Reader
	writer *resp.Writer
	server *Server
	ctx    *command.Context

	subscriber *pubsub.Subscriber // non-nil once this client has SUBSCRIBEd to anything
}

func newClient(conn net.Conn, s *Server) *client {
	c := &client{
		conn:   conn,
		reader: resp.NewReader(conn),
		writer: resp.NewWriter(conn),
		server: s,
	}
	c.ctx = &command.Context{
		Store:     s.Store,
		PubSub:    s.PubSub,
		Propagate: s.propagate, // fans out to AOF + connected replicas; see server.go
	}
	return c
}

// handle is the per-connection read loop, run in its own goroutine.
// Returns (and the connection is closed) when the client disconnects or
// a fatal protocol error occurs.
func (c *client) handle() {
	defer c.cleanup()

	for {
		val, err := c.reader.Read()
		if err != nil {
			if err != io.EOF {
				log.Printf("server: read error from %s: %v", c.conn.RemoteAddr(), err)
			}
			return
		}

		argv, err := val.AsStrings()
		if err != nil || len(argv) == 0 {
			c.writer.WriteError("ERR protocol error: expected command array")
			continue
		}

		name := strings.ToUpper(argv[0])

		switch name {
		case "PSYNC":
			// This connection is a replica requesting sync. Handle the
			// handshake, then hand the connection off to the
			// replication layer entirely — a replica connection never
			// goes through normal command dispatch again.
			c.handlePSYNC(argv)
			return

		case "SUBSCRIBE":
			c.handleSubscribe(argv[1:])
			continue

		case "UNSUBSCRIBE":
			c.handleUnsubscribe(argv[1:])
			continue

		default:
			reply := c.server.Disp.Dispatch(c.ctx, argv)
			if err := c.writer.Write(reply); err != nil {
				log.Printf("server: write error to %s: %v", c.conn.RemoteAddr(), err)
				return
			}
		}
	}
}

// handlePSYNC runs the master-side sync handshake and, on success,
// attaches this connection to the replication master for live
// streaming. Requires the server to have been started with replication
// enabled (Master != nil) — a server with no Master configured rejects
// PSYNC outright.
func (c *client) handlePSYNC(argv []string) {
	if c.server.Master == nil {
		c.writer.WriteError("ERR this server is not configured as a replication master")
		return
	}
	if len(argv) < 2 {
		c.writer.WriteError("ERR PSYNC requires an offset argument")
		return
	}
	requestedOffset, err := strconv.ParseInt(argv[1], 10, 64)
	if err != nil {
		c.writer.WriteError("ERR invalid offset")
		return
	}

	if err := replication.HandleSyncRequest(c.conn, c.server.Master, c.server.Store, c.server.rdbPath, requestedOffset); err != nil {
		log.Printf("server: sync handshake with %s failed: %v", c.conn.RemoteAddr(), err)
		return
	}

	log.Printf("server: replica %s synced, attaching for live streaming", c.conn.RemoteAddr())
	detach := c.server.Master.AttachReplica(c.conn)
	defer detach()

	// After the handshake, this connection's only job is to stay open
	// so Master's per-replica writeLoop can keep writing to it. We
	// still read from it (rather than blocking forever) so a closed
	// connection is detected promptly instead of leaking a goroutine —
	// real replicas periodically send REPLCONF ACK <offset> on this
	// same connection to report progress, which isn't implemented here,
	// so any read at all is treated as "keep waiting," and only a read
	// error (disconnect) ends the loop.
	buf := make([]byte, 1)
	for {
		if _, err := c.conn.Read(buf); err != nil {
			return
		}
	}
}

// handleSubscribe processes a SUBSCRIBE command, adding this client to
// each named channel and — on the *first* SUBSCRIBE this connection has
// ever issued — starting a background goroutine that forwards published
// messages to the client as RESP push messages.
func (c *client) handleSubscribe(channels []string) {
	if len(channels) == 0 {
		c.writer.WriteError("ERR SUBSCRIBE requires at least one channel")
		return
	}
	if c.subscriber == nil {
		c.subscriber = c.server.PubSub.NewSubscriber()
		go c.forwardMessages()
	}
	for _, ch := range channels {
		c.server.PubSub.Subscribe(c.subscriber, ch)
		// Real Redis replies to each SUBSCRIBE with a push-style array:
		// ["subscribe", channel, <total subscribed channel count>]. We
		// approximate the count as "at least 1" per confirmation rather
		// than tracking an exact per-client channel count, which is a
		// minor simplification — good enough for clients that just want
		// confirmation, not exact enough for a client relying on the
		// count to know exactly how many channels it's on.
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("subscribe"),
			resp.BulkStringValue(ch),
			resp.IntegerValue(1),
		})
		c.writer.Write(reply)
	}
}

func (c *client) handleUnsubscribe(channels []string) {
	if c.subscriber == nil {
		return // never subscribed to anything; nothing to do
	}
	if len(channels) == 0 {
		c.server.PubSub.UnsubscribeAll(c.subscriber)
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("unsubscribe"),
			resp.NullBulk(),
			resp.IntegerValue(0),
		})
		c.writer.Write(reply)
		return
	}
	for _, ch := range channels {
		c.server.PubSub.Unsubscribe(c.subscriber, ch)
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("unsubscribe"),
			resp.BulkStringValue(ch),
			resp.IntegerValue(0),
		})
		c.writer.Write(reply)
	}
}

// forwardMessages runs for the lifetime of a subscriber connection,
// relaying published messages from the subscriber's mailbox out over
// the TCP connection as RESP push arrays: ["message", channel, payload].
// Runs in its own goroutine so a slow client reading messages doesn't
// block anything else — same pattern as the replication write loop.
func (c *client) forwardMessages() {
	for msg := range c.subscriber.Msgs {
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("message"),
			resp.BulkStringValue(msg.Channel),
			resp.BulkStringValue(msg.Payload),
		})
		if err := c.writer.Write(reply); err != nil {
			return // connection is dead; cleanup() will handle unsubscribing
		}
	}
}

func (c *client) cleanup() {
	if c.subscriber != nil {
		c.server.PubSub.UnsubscribeAll(c.subscriber)
	}
	c.conn.Close()
}
