package command

import (
	"errors"
	"strconv"
	"time"

	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// GET key
func cmdGet(ctx *Context, args []string) resp.Value {
	val, ok, err := ctx.Store.GetString(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if !ok {
		return resp.NullBulk()
	}
	return resp.BulkStringValue(val)
}

// SET key value [EX seconds] [KEEPTTL]
//
// Only a small subset of real Redis SET's many option flags (NX, XX, EX,
// PX, EXAT, PXAT, KEEPTTL, GET) is implemented here — EX and KEEPTTL —
// since those cover the common cases (set with expiry, set preserving
// existing expiry) without the combinatorial complexity of the full
// option set. Worth naming as a deliberate scope cut, not an oversight.
func cmdSet(ctx *Context, args []string) resp.Value {
	key, val := args[0], args[1]
	rest := args[2:]

	keepTTL := false
	var expireSeconds int64 = -1

	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case "EX":
			if i+1 >= len(rest) {
				return resp.ErrorValue("ERR syntax error")
			}
			secs, err := strconv.ParseInt(rest[i+1], 10, 64)
			if err != nil {
				return resp.ErrorValue("ERR value is not an integer or out of range")
			}
			expireSeconds = secs
			i++
		case "KEEPTTL":
			keepTTL = true
		default:
			return resp.ErrorValue("ERR syntax error")
		}
	}

	switch {
	case keepTTL:
		ctx.Store.SetStringKeepTTL(key, val)
	default:
		ctx.Store.SetString(key, val)
		if expireSeconds >= 0 {
			ctx.Store.SetTTL(key, timeNowPlusSeconds(expireSeconds))
		}
	}
	return resp.SimpleStringValue("OK")
}

// APPEND key value
func cmdAppend(ctx *Context, args []string) resp.Value {
	newLen, err := ctx.Store.Append(args[0], args[1])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(newLen))
}

// STRLEN key
func cmdStrLen(ctx *Context, args []string) resp.Value {
	n, err := ctx.Store.StrLen(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(n))
}

// INCR key
func cmdIncr(ctx *Context, args []string) resp.Value {
	return doIncr(ctx, args[0], 1)
}

// DECR key
func cmdDecr(ctx *Context, args []string) resp.Value {
	return doIncr(ctx, args[0], -1)
}

// INCRBY key delta
func cmdIncrBy(ctx *Context, args []string) resp.Value {
	delta, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return resp.ErrorValue("ERR value is not an integer or out of range")
	}
	return doIncr(ctx, args[0], delta)
}

func doIncr(ctx *Context, key string, delta int64) resp.Value {
	newVal, err := ctx.Store.Incr(key, delta)
	if err != nil {
		if errors.Is(err, store.ErrWrongType) {
			return resp.ErrorValue(err.Error())
		}
		// Covers "not an integer" and overflow — both surface as a
		// plain ERR reply, matching real Redis's error style for INCR.
		return resp.Errorf("ERR %s", err.Error())
	}
	return resp.IntegerValue(newVal)
}

// GETSET key value
func cmdGetSet(ctx *Context, args []string) resp.Value {
	oldVal, had, err := ctx.Store.GetSet(args[0], args[1])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if !had {
		return resp.NullBulk()
	}
	return resp.BulkStringValue(oldVal)
}

// --- shared helpers used across command files -----------------------------

// wrongTypeOrErr converts a store-layer error into the right RESP error
// reply. store.ErrWrongType has a fixed, Redis-matching message; other
// errors are wrapped as generic ERR replies.
func wrongTypeOrErr(err error) resp.Value {
	if errors.Is(err, store.ErrWrongType) {
		return resp.ErrorValue(err.Error())
	}
	return resp.Errorf("ERR %s", err.Error())
}
func timeNowPlusSeconds(secs int64) time.Time {
	return time.Now().Add(time.Duration(secs) * time.Second)
}
