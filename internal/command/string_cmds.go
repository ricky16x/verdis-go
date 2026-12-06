package command

import (
	"errors"
	"math"
	"strconv"
	"strings"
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

const maxExpireSeconds = math.MaxInt64 / int64(time.Second)

// SET key value [EX seconds] [PXAT ms] [KEEPTTL]
func cmdSet(ctx *Context, args []string) resp.Value {
	key, val := args[0], args[1]
	rest := args[2:]

	keepTTL := false
	hasEX := false
	hasPXAT := false
	var expiresAt time.Time

	for i := 0; i < len(rest); i++ {
		opt := strings.ToUpper(rest[i])
		switch opt {
		case "EX":
			if i+1 >= len(rest) {
				return resp.ErrorValue("ERR syntax error")
			}
			secs, err := strconv.ParseInt(rest[i+1], 10, 64)
			if err != nil {
				return resp.ErrorValue("ERR value is not an integer or out of range")
			}
			if secs <= 0 || secs > maxExpireSeconds {
				return resp.ErrorValue("ERR invalid expire time in 'set' command")
			}
			expiresAt = timeNowPlusSeconds(secs)
			hasEX = true
			i++
		case "PXAT":
			if i+1 >= len(rest) {
				return resp.ErrorValue("ERR syntax error")
			}
			ms, err := strconv.ParseInt(rest[i+1], 10, 64)
			if err != nil {
				return resp.ErrorValue("ERR value is not an integer or out of range")
			}
			if ms <= 0 {
				return resp.ErrorValue("ERR invalid expire time in 'set' command")
			}
			expiresAt = time.UnixMilli(ms)
			hasPXAT = true
			i++
		case "KEEPTTL":
			keepTTL = true
		default:
			return resp.ErrorValue("ERR syntax error")
		}
	}

	if keepTTL && (hasEX || hasPXAT) {
		return resp.ErrorValue("ERR syntax error")
	}
	if hasEX && hasPXAT {
		return resp.ErrorValue("ERR syntax error")
	}

	switch {
	case keepTTL:
		ctx.Store.SetStringKeepTTL(key, val)
	case hasEX || hasPXAT:
		ctx.Store.SetStringWithTTL(key, val, expiresAt)
		ctx.setPropagate("SET", []string{key, val, "PXAT", strconv.FormatInt(expiresAt.UnixMilli(), 10)})
	default:
		ctx.Store.SetString(key, val)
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
