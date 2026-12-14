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
	if count == 0 {
		ctx.skipPropagate()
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
	if seconds > maxExpireSeconds {
		return resp.ErrorValue("ERR invalid expire time in 'expire' command")
	}
	if seconds <= 0 {
		if ctx.Store.Delete(key) {
			ctx.setPropagate("DEL", []string{key})
			return resp.IntegerValue(1)
		}
		ctx.skipPropagate()
		return resp.IntegerValue(0)
	}
	at := time.Now().Add(time.Duration(seconds) * time.Second)
	if ctx.Store.SetTTL(key, at) {
		ctx.setPropagate("PEXPIREAT", []string{key, strconv.FormatInt(at.UnixMilli(), 10)})
		return resp.IntegerValue(1)
	}
	ctx.skipPropagate()
	return resp.IntegerValue(0)
}

// PEXPIREAT key unix-time-milliseconds
func cmdPExpireAt(ctx *Context, args []string) resp.Value {
	key := args[0]
	ms, err := strconv.ParseInt(args[1], 10, 64)
	if err != nil {
		return resp.ErrorValue("ERR value is not an integer or out of range")
	}
	at := time.UnixMilli(ms)
	// When replaying a log, a deadline that has passed since must still be
	// recorded rather than acted on: a later command may extend or remove it.
	if !at.After(time.Now()) && !ctx.Store.PassiveExpiry() {
		if ctx.Store.Delete(key) {
			ctx.setPropagate("DEL", []string{key})
			return resp.IntegerValue(1)
		}
		ctx.skipPropagate()
		return resp.IntegerValue(0)
	}
	if ctx.Store.SetTTL(key, at) {
		return resp.IntegerValue(1)
	}
	ctx.skipPropagate()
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
	secs := int64(ttl / time.Second)
	if ttl%time.Second >= 500*time.Millisecond {
		secs++ // round to nearest without overflowing on huge TTLs
	}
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
	ctx.skipPropagate()
	return resp.IntegerValue(0)
}

// KEYS pattern — supports glob-style * ? [...] matching.
func cmdKeys(ctx *Context, args []string) resp.Value {
	pattern := "*"
	if len(args) > 0 {
		pattern = args[0]
	}
	keys := ctx.Store.Keys()
	elems := make([]resp.Value, 0, len(keys))
	for _, k := range keys {
		if matchGlob(pattern, k) {
			elems = append(elems, resp.BulkStringValue(k))
		}
	}
	return resp.ArrayValue(elems)
}

// matchGlob matches Redis-style glob patterns (*, ?, [abc], [^abc], \x).
func matchGlob(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	pi, si := 0, 0
	starIdx, matchIdx := -1, 0

	for si < len(s) {
		if pi < len(pattern) && pattern[pi] == '\\' && pi+1 < len(pattern) {
			if pattern[pi+1] == s[si] {
				pi += 2
				si++
				continue
			}
		} else if pi < len(pattern) && pattern[pi] == '?' {
			pi++
			si++
			continue
		} else if pi < len(pattern) && pattern[pi] == '*' {
			starIdx = pi
			matchIdx = si
			pi++
			continue
		} else if pi < len(pattern) && pattern[pi] == '[' {
			if nextPi, ok := matchCharClass(pattern[pi:], s[si]); ok {
				pi += nextPi
				si++
				continue
			}
		} else if pi < len(pattern) && pattern[pi] == s[si] {
			pi++
			si++
			continue
		}

		if starIdx != -1 {
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			return false
		}
	}

	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func matchCharClass(pat string, ch byte) (int, bool) {
	if len(pat) < 2 || pat[0] != '[' {
		return 0, false
	}
	i := 1
	negate := false
	if i < len(pat) && (pat[i] == '^' || pat[i] == '!') {
		negate = true
		i++
	}
	matched := false
	closed := false
	for i < len(pat) {
		if pat[i] == ']' {
			closed = true
			i++
			break
		}
		if i+2 < len(pat) && pat[i+1] == '-' && pat[i+2] != ']' {
			lo, hi := pat[i], pat[i+2]
			if ch >= lo && ch <= hi {
				matched = true
			}
			i += 3
			continue
		}
		if pat[i] == ch {
			matched = true
		}
		i++
	}
	if !closed {
		return 0, false
	}
	if negate {
		matched = !matched
	}
	return i, matched
}
