package command

import (
	"strconv"
	"time"

	"verdis-go/internal/resp"
)

// --- Connection / misc ---------------------------------------------------

func cmdPing(ctx *Context, args []string) resp.Value {
	if len(args) == 0 {
		return resp.SimpleStringValue("PONG")
	}
	// PING with an argument echoes it back, matching real Redis.
	return resp.BulkStringValue(args[0])
}

func cmdEcho(ctx *Context, args []string) resp.Value {
	return resp.BulkStringValue(args[0])
}

// --- Key commands ----------------------------------------------------------

// DEL key [key ...]
func cmdDel(ctx *Context, args []string) resp.Value {
	var count int64
	for _, key := range args {
		if ctx.Store.Delete(key) {
			count++
		}
	}
	return resp.IntegerValue(count)
}

// EXISTS key [key ...] — counts how many of the given keys exist,
// matching real Redis (a key repeated twice in the args counts twice).
func cmdExists(ctx *Context, args []string) resp.Value {
	var count int64
	for _, key := range args {
		if ctx.Store.Exists(key) {
			count++
		}
	}
	return resp.IntegerValue(count)
}

// EXPIRE key seconds
func cmdExpire(ctx *Context, args []string) resp.Value {
	key := args[0]
	seconds, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return resp.ErrorValue("ERR value is not an integer or out of range")
	}
	at := time.Now().Add(time.Duration(seconds) * time.Second)
	if ctx.Store.SetTTL(key, at) {
		return resp.IntegerValue(1)
	}
	return resp.IntegerValue(0)
}

// TTL key — returns remaining seconds, -1 if no expiry, -2 if the key
// doesn't exist. Matches real Redis's three-way TTL semantics exactly.
func cmdTTL(ctx *Context, args []string) resp.Value {
	key := args[0]
	ttl, hasTTL, exists := ctx.Store.TTL(key)
	if !exists {
		return resp.IntegerValue(-2)
	}
	if !hasTTL {
		return resp.IntegerValue(-1)
	}
	secs := int64(ttl.Seconds())
	if secs < 0 {
		secs = 0
	}
	return resp.IntegerValue(secs)
}

// PERSIST key — removes an existing TTL, making the key permanent.
func cmdPersist(ctx *Context, args []string) resp.Value {
	key := args[0]
	if ctx.Store.Persist(key) {
		return resp.IntegerValue(1)
	}
	return resp.IntegerValue(0)
}

// KEYS pattern — NOTE: pattern matching (glob-style * ? [] ) is not
// implemented here; this returns *all* keys regardless of the pattern
// argument. Real Redis supports full glob matching. This is a known,
// documented simplification — worth calling out explicitly rather than
// silently pretending pattern support exists. Wiring in Go's
// path.Match (close enough to glob syntax) would close this gap if
// needed later.
func cmdKeys(ctx *Context, args []string) resp.Value {
	keys := ctx.Store.Keys()
	elems := make([]resp.Value, 0, len(keys))
	for _, k := range keys {
		elems = append(elems, resp.BulkStringValue(k))
	}
	return resp.ArrayValue(elems)
}
