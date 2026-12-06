package command

import (
	"strconv"

	"verdis-go/internal/resp"
)

// LPUSH key value [value ...]
func cmdLPush(ctx *Context, args []string) resp.Value {
	newLen, err := ctx.Store.LPush(args[0], args[1:]...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(newLen))
}

// RPUSH key value [value ...]
func cmdRPush(ctx *Context, args []string) resp.Value {
	newLen, err := ctx.Store.RPush(args[0], args[1:]...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(newLen))
}

// LPOP key [count]
//
// Real Redis's LPOP has two reply shapes depending on whether count was
// given: no count -> a single bulk string (or nil). With count -> an
// array (or nil array). This distinction matters for client library
// compatibility, so it's handled explicitly rather than always
// returning an array.
func cmdLPop(ctx *Context, args []string) resp.Value {
	count := 1
	hadCount := false
	if len(args) >= 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 {
			return resp.ErrorValue("ERR value is not an integer or out of range")
		}
		count = n
		hadCount = true
	}

	vals, err := ctx.Store.LPop(args[0], count)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if len(vals) == 0 {
		ctx.skipPropagate()
	}

	if !hadCount {
		if len(vals) == 0 {
			return resp.NullBulk()
		}
		return resp.BulkStringValue(vals[0])
	}
	if len(vals) == 0 {
		return resp.NullArray()
	}
	return stringsToArray(vals)
}

// RPOP key [count] — same reply-shape rules as LPOP.
func cmdRPop(ctx *Context, args []string) resp.Value {
	count := 1
	hadCount := false
	if len(args) >= 2 {
		n, err := strconv.Atoi(args[1])
		if err != nil || n < 0 {
			return resp.ErrorValue("ERR value is not an integer or out of range")
		}
		count = n
		hadCount = true
	}

	vals, err := ctx.Store.RPop(args[0], count)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if len(vals) == 0 {
		ctx.skipPropagate()
	}

	if !hadCount {
		if len(vals) == 0 {
			return resp.NullBulk()
		}
		return resp.BulkStringValue(vals[0])
	}
	if len(vals) == 0 {
		return resp.NullArray()
	}
	return stringsToArray(vals)
}

// LLEN key
func cmdLLen(ctx *Context, args []string) resp.Value {
	n, err := ctx.Store.LLen(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(n))
}

// LRANGE key start stop
func cmdLRange(ctx *Context, args []string) resp.Value {
	start, err1 := strconv.Atoi(args[1])
	stop, err2 := strconv.Atoi(args[2])
	if err1 != nil || err2 != nil {
		return resp.ErrorValue("ERR value is not an integer or out of range")
	}
	vals, err := ctx.Store.LRange(args[0], start, stop)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(vals)
}

// LINDEX key index
func cmdLIndex(ctx *Context, args []string) resp.Value {
	idx, err := strconv.Atoi(args[1])
	if err != nil {
		return resp.ErrorValue("ERR value is not an integer or out of range")
	}
	val, ok, serr := ctx.Store.LIndex(args[0], idx)
	if serr != nil {
		return wrongTypeOrErr(serr)
	}
	if !ok {
		return resp.NullBulk()
	}
	return resp.BulkStringValue(val)
}

// --- shared helper ---------------------------------------------------------

// stringsToArray converts a []string into a RESP array of bulk strings.
// Used across list/hash/set commands that return multiple values.
func stringsToArray(vals []string) resp.Value {
	elems := make([]resp.Value, 0, len(vals))
	for _, v := range vals {
		elems = append(elems, resp.BulkStringValue(v))
	}
	return resp.ArrayValue(elems)
}
