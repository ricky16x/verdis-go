// Package command wires RESP protocol requests to the store engine. Each
// Redis command (GET, SET, LPUSH, ...) has a Handler function here; the
// Dispatcher looks up the right handler by command name and invokes it.
package command

import (
	"strings"
	"sync"

	"verdis-go/internal/pubsub"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// Handler processes one command's arguments (not including the command
// name itself) and returns the RESP reply to send back to the client.
// ctx carries per-connection state a handler might need (e.g. which
// pub/sub channels this client is subscribed to).
type Handler func(ctx *Context, args []string) resp.Value

// Context is passed to every handler. It bundles the shared server-wide
// dependencies (store, pubsub broker) plus anything specific to the
// connection issuing the command.
type Context struct {
	Store  *store.Store
	PubSub *pubsub.Broker

	// Propagate, if non-nil, is called by write commands after they
	// successfully mutate the store, so the replication layer
	// (internal/replication) can forward the command to connected
	// replicas. Read-only commands never call this. A nil Propagate
	// (e.g. a plain non-replicated server) is a safe no-op.
	Propagate func(cmdName string, args []string)

	// Replaying is set when commands come from a log (AOF, RDB or a master's
	// stream) instead of a client. Surplus arguments are then ignored rather
	// than rejected, because older versions accepted and logged them.
	Replaying bool

	propName string
	propArgs []string
	hasProp  bool
	skipProp bool
}

func (c *Context) setPropagate(name string, args []string) {
	c.propName = name
	c.propArgs = args
	c.hasProp = true
}

func (c *Context) skipPropagate() {
	c.skipProp = true
}

// Dispatcher holds the command name -> Handler table.
type Dispatcher struct {
	handlers map[string]registeredCmd
	writeMu  sync.Mutex // serializes write execution + propagation so apply order == AOF/replica order
}

type registeredCmd struct {
	handler Handler
	isWrite bool // write commands get propagated to replicas
	minArgs int  // argument count validation (not counting the command name)
	maxArgs int  // or unlimited
}

// unlimited marks a command that takes any number of trailing arguments, or
// (SET) validates them itself.
const unlimited = -1

// NewDispatcher builds the full command table. This is the single place
// that lists every command the server supports — handy as a reference
// for "what's implemented" without grepping the whole codebase.
func NewDispatcher() *Dispatcher {
	d := &Dispatcher{handlers: make(map[string]registeredCmd)}

	// Connection / misc
	d.register("PING", cmdPing, false, 0, 1)
	d.register("ECHO", cmdEcho, false, 1, 1)

	// Key commands
	d.register("DEL", cmdDel, true, 1, unlimited)
	d.register("EXISTS", cmdExists, false, 1, unlimited)
	d.register("EXPIRE", cmdExpire, true, 2, 2)
	d.register("PEXPIREAT", cmdPExpireAt, true, 2, 2)
	d.register("TTL", cmdTTL, false, 1, 1)
	d.register("PERSIST", cmdPersist, true, 1, 1)
	d.register("KEYS", cmdKeys, false, 0, 1)

	// String commands
	d.register("GET", cmdGet, false, 1, 1)
	d.register("SET", cmdSet, true, 2, unlimited)
	d.register("APPEND", cmdAppend, true, 2, 2)
	d.register("STRLEN", cmdStrLen, false, 1, 1)
	d.register("INCR", cmdIncr, true, 1, 1)
	d.register("DECR", cmdDecr, true, 1, 1)
	d.register("INCRBY", cmdIncrBy, true, 2, 2)
	d.register("GETSET", cmdGetSet, true, 2, 2)

	// List commands
	d.register("LPUSH", cmdLPush, true, 2, unlimited)
	d.register("RPUSH", cmdRPush, true, 2, unlimited)
	d.register("LPOP", cmdLPop, true, 1, 2)
	d.register("RPOP", cmdRPop, true, 1, 2)
	d.register("LLEN", cmdLLen, false, 1, 1)
	d.register("LRANGE", cmdLRange, false, 3, 3)
	d.register("LINDEX", cmdLIndex, false, 2, 2)

	// Hash commands
	d.register("HSET", cmdHSet, true, 3, unlimited)
	d.register("HGET", cmdHGet, false, 2, 2)
	d.register("HDEL", cmdHDel, true, 2, unlimited)
	d.register("HGETALL", cmdHGetAll, false, 1, 1)
	d.register("HLEN", cmdHLen, false, 1, 1)
	d.register("HEXISTS", cmdHExists, false, 2, 2)
	d.register("HKEYS", cmdHKeys, false, 1, 1)
	d.register("HVALS", cmdHVals, false, 1, 1)

	// Set commands
	d.register("SADD", cmdSAdd, true, 2, unlimited)
	d.register("SREM", cmdSRem, true, 2, unlimited)
	d.register("SISMEMBER", cmdSIsMember, false, 2, 2)
	d.register("SMEMBERS", cmdSMembers, false, 1, 1)
	d.register("SCARD", cmdSCard, false, 1, 1)
	d.register("SINTER", cmdSInter, false, 1, unlimited)
	d.register("SUNION", cmdSUnion, false, 1, unlimited)
	d.register("SDIFF", cmdSDiff, false, 1, unlimited)

	// Pub/Sub commands
	d.register("PUBLISH", cmdPublish, false, 2, 2)
	// SUBSCRIBE/UNSUBSCRIBE are handled specially in the server layer
	// rather than here, because they change how the connection behaves
	// for all subsequent reads (switches into subscriber mode) — that's
	// connection-level state, not a one-shot command/reply.

	return d
}

func (d *Dispatcher) register(name string, h Handler, isWrite bool, minArgs, maxArgs int) {
	d.handlers[name] = registeredCmd{handler: h, isWrite: isWrite, minArgs: minArgs, maxArgs: maxArgs}
}

// Dispatch looks up and invokes the handler for a parsed client command.
// argv[0] is the command name; argv[1:] are its arguments.
func (d *Dispatcher) Dispatch(ctx *Context, argv []string) resp.Value {
	if len(argv) == 0 {
		return resp.ErrorValue("ERR empty command")
	}
	name := strings.ToUpper(argv[0])
	args := argv[1:]

	cmd, ok := d.handlers[name]
	if !ok {
		return resp.ErrorValue("ERR unknown command")
	}
	tooMany := cmd.maxArgs != unlimited && len(args) > cmd.maxArgs && !ctx.Replaying
	if len(args) < cmd.minArgs || tooMany {
		return resp.Errorf("ERR wrong number of arguments for '%s' command", strings.ToLower(name))
	}

	if cmd.isWrite {
		d.writeMu.Lock()
		defer d.writeMu.Unlock()
	}

	ctx.hasProp = false
	ctx.skipProp = false
	ctx.propName = ""
	ctx.propArgs = nil

	reply := cmd.handler(ctx, args)

	// Only propagate to replicas if the command is a write AND it didn't
	// fail. A failed write (e.g. WRONGTYPE) must never be replicated —
	// replaying it on the replica would either error identically (harmless
	// but noisy) or, worse, diverge if the replica's state differs
	// slightly. Checking the reply type is a simple, effective guard.
	if cmd.isWrite && reply.Type != resp.Error && ctx.Propagate != nil && !ctx.skipProp {
		if ctx.hasProp {
			ctx.Propagate(ctx.propName, ctx.propArgs)
		} else {
			ctx.Propagate(name, argv[1:])
		}
	}

	return reply
}

// IsWriteCommand reports whether name is a write command, used by the
// replica-mode read-only guard in the server layer (replicas should
// reject direct writes from clients — only the master's replication
// stream may write).
func (d *Dispatcher) IsWriteCommand(name string) bool {
	cmd, ok := d.handlers[strings.ToUpper(name)]
	return ok && cmd.isWrite
}

// WithWriteLock executes fn while holding the dispatcher's write lock,
// ensuring no write commands execute or propagate concurrently.
func (d *Dispatcher) WithWriteLock(fn func()) {
	d.writeMu.Lock()
	defer d.writeMu.Unlock()
	fn()
}
