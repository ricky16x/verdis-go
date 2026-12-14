package server

import (
	"crypto/subtle"
	"io"
	"log"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"

	"verdis-go/internal/command"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/replication"
	"verdis-go/internal/resp"
)

type client struct {
	conn          net.Conn
	reader        *resp.Reader
	writer        *resp.Writer
	writeMu       sync.Mutex
	server        *Server
	ctx           *command.Context
	authenticated bool

	// subscriber is non-nil only while subscribed to at least one channel;
	// forwardDone closes once its forwarding goroutine has exited.
	subscriber  *pubsub.Subscriber
	forwardDone chan struct{}
}

func newClient(conn net.Conn, s *Server) *client {
	c := &client{
		conn:          conn,
		reader:        resp.NewReader(conn),
		writer:        resp.NewWriter(conn),
		server:        s,
		authenticated: s.RequirePass == "",
	}
	c.ctx = &command.Context{
		Store:     s.Store,
		PubSub:    s.PubSub,
		Propagate: s.Propagate,
	}
	return c
}

func (c *client) write(v resp.Value) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.writer.Write(v)
}

func (c *client) writeError(msg string) error {
	return c.write(resp.ErrorValue(msg))
}

// handle is the per-connection read loop, run in its own goroutine.
func (c *client) handle() {
	defer c.cleanup()
	defer func() {
		if r := recover(); r != nil {
			log.Printf("server: panic in client %s: %v\n%s", c.conn.RemoteAddr(), r, debug.Stack())
		}
	}()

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
			_ = c.writeError("ERR protocol error: expected command array")
			continue
		}

		name := strings.ToUpper(argv[0])

		if name == "AUTH" {
			c.handleAuth(argv[1:])
			continue
		}
		if !c.authenticated {
			_ = c.writeError("NOAUTH Authentication required.")
			continue
		}

		if c.server.ReadOnly && c.server.Disp.IsWriteCommand(name) {
			_ = c.writeError("READONLY You can't write against a read only replica.")
			continue
		}

		if c.subscriber != nil {
			switch name {
			case "SUBSCRIBE":
				c.handleSubscribe(argv[1:])
			case "UNSUBSCRIBE":
				c.handleUnsubscribe(argv[1:])
			case "PING":
				payload := ""
				if len(argv) > 1 {
					payload = argv[1]
				}
				_ = c.write(resp.ArrayValue([]resp.Value{
					resp.BulkStringValue("pong"),
					resp.BulkStringValue(payload),
				}))
			case "QUIT":
				_ = c.write(resp.SimpleStringValue("OK"))
				return
			default:
				_ = c.writeError("ERR only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT are allowed in this context")
			}
			continue
		}

		switch name {
		case "QUIT":
			_ = c.write(resp.SimpleStringValue("OK"))
			return

		case "BGREWRITEAOF":
			c.handleRewriteAOF(argv[1:])
			continue

		case "PSYNC":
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
			if err := c.write(reply); err != nil {
				log.Printf("server: write error to %s: %v", c.conn.RemoteAddr(), err)
				return
			}
		}
	}
}

func (c *client) handleAuth(args []string) {
	if len(args) != 1 {
		_ = c.writeError("ERR wrong number of arguments for 'auth' command")
		return
	}
	if c.server.RequirePass == "" {
		_ = c.writeError("ERR Client sent AUTH, but no password is set")
		return
	}
	if subtle.ConstantTimeCompare([]byte(args[0]), []byte(c.server.RequirePass)) == 1 {
		c.authenticated = true
		_ = c.write(resp.SimpleStringValue("OK"))
		return
	}
	_ = c.writeError("WRONGPASS invalid username-password pair or user is disabled.")
}

func (c *client) handleRewriteAOF(args []string) {
	if len(args) != 0 {
		_ = c.writeError("ERR wrong number of arguments for 'bgrewriteaof' command")
		return
	}
	if c.server.AOF == nil {
		_ = c.writeError("ERR AOF persistence is disabled")
		return
	}
	if err := c.server.AOF.RequestRewrite(); err != nil {
		_ = c.writeError("ERR " + err.Error())
		return
	}
	_ = c.write(resp.SimpleStringValue("Background append only file rewriting started"))
}

func (c *client) handlePSYNC(argv []string) {
	if c.server.Master == nil {
		_ = c.writeError("ERR this server is not configured as a replication master")
		return
	}

	requestedReplID := "?"
	var offsetArg string
	switch {
	case len(argv) >= 3:
		requestedReplID = argv[1]
		offsetArg = argv[2]
	case len(argv) == 2:
		offsetArg = argv[1]
	default:
		_ = c.writeError("ERR PSYNC requires an offset argument")
		return
	}

	requestedOffset, err := strconv.ParseInt(offsetArg, 10, 64)
	if err != nil {
		_ = c.writeError("ERR invalid offset")
		return
	}

	detach, err := replication.HandleSyncRequest(c.conn, c.server.Master, c.server.Store, c.server.Disp, requestedReplID, requestedOffset)
	if err != nil {
		log.Printf("server: sync handshake with %s failed: %v", c.conn.RemoteAddr(), err)
		return
	}
	defer detach()

	log.Printf("server: replica %s synced, attaching for live streaming", c.conn.RemoteAddr())

	buf := make([]byte, 1)
	for {
		if _, err := c.conn.Read(buf); err != nil {
			return
		}
	}
}

func (c *client) handleSubscribe(channels []string) {
	if len(channels) == 0 {
		_ = c.writeError("ERR SUBSCRIBE requires at least one channel")
		return
	}
	if c.subscriber == nil {
		c.subscriber = c.server.PubSub.NewSubscriber()
		c.forwardDone = make(chan struct{})
		go c.forwardMessages(c.subscriber, c.forwardDone)
	}
	for _, ch := range channels {
		// Hold writeMu so no message on ch can be sent before the
		// confirmation.
		c.writeMu.Lock()
		count := c.server.PubSub.Subscribe(c.subscriber, ch)
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("subscribe"),
			resp.BulkStringValue(ch),
			resp.IntegerValue(int64(count)),
		})
		_ = c.writer.Write(reply)
		c.writeMu.Unlock()
	}
}

func (c *client) handleUnsubscribe(channels []string) {
	if len(channels) == 0 {
		if c.subscriber != nil {
			channels = c.server.PubSub.Channels(c.subscriber)
		}
		if len(channels) == 0 {
			c.writeUnsubscribed(resp.NullBulk(), 0)
			return
		}
	}
	for _, ch := range channels {
		count := 0
		if c.subscriber != nil {
			count = c.server.PubSub.Unsubscribe(c.subscriber, ch)
			if count == 0 {
				c.endSubscription()
			}
		}
		c.writeUnsubscribed(resp.BulkStringValue(ch), count)
	}
}

func (c *client) writeUnsubscribed(channel resp.Value, count int) {
	_ = c.write(resp.ArrayValue([]resp.Value{
		resp.BulkStringValue("unsubscribe"),
		channel,
		resp.IntegerValue(int64(count)),
	}))
}

// endSubscription returns the connection to normal command mode. It waits
// for already-queued messages to be written, so none of them can land in the
// middle of later command replies.
func (c *client) endSubscription() {
	c.server.PubSub.RemoveSubscriber(c.subscriber)
	<-c.forwardDone
	c.subscriber = nil
}

func (c *client) forwardMessages(sub *pubsub.Subscriber, done chan struct{}) {
	defer close(done)
	for msg := range sub.Msgs {
		reply := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("message"),
			resp.BulkStringValue(msg.Channel),
			resp.BulkStringValue(msg.Payload),
		})
		if err := c.write(reply); err != nil {
			return
		}
	}
}

func (c *client) cleanup() {
	if c.subscriber != nil {
		c.server.PubSub.RemoveSubscriber(c.subscriber)
	}
	c.server.untrackConn(c.conn)
	_ = c.conn.Close()
}
