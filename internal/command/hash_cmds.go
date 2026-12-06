package command

import (
	"verdis-go/internal/resp"
)

// HSET key field value [field value ...]
func cmdHSet(ctx *Context, args []string) resp.Value {
	if len(args)%2 != 1 {
		// args = [key, field1, val1, field2, val2, ...] — after the key,
		// remaining args must come in pairs.
		return resp.ErrorValue("ERR wrong number of arguments for 'hset' command")
	}
	key := args[0]
	fields := make(map[string]string, (len(args)-1)/2)
	for i := 1; i < len(args); i += 2 {
		fields[args[i]] = args[i+1]
	}
	created, err := ctx.Store.HSet(key, fields)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(created))
}

// HGET key field
func cmdHGet(ctx *Context, args []string) resp.Value {
	val, ok, err := ctx.Store.HGet(args[0], args[1])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if !ok {
		return resp.NullBulk()
	}
	return resp.BulkStringValue(val)
}

// HDEL key field [field ...]
func cmdHDel(ctx *Context, args []string) resp.Value {
	removed, err := ctx.Store.HDel(args[0], args[1:]...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if removed == 0 {
		ctx.skipPropagate()
	}
	return resp.IntegerValue(int64(removed))
}

// HGETALL key — replies as a flat array [field1, val1, field2, val2, ...],
// matching real Redis's HGETALL wire format (not a nested structure).
func cmdHGetAll(ctx *Context, args []string) resp.Value {
	fields, err := ctx.Store.HGetAll(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	elems := make([]resp.Value, 0, len(fields)*2)
	for f, v := range fields {
		elems = append(elems, resp.BulkStringValue(f), resp.BulkStringValue(v))
	}
	return resp.ArrayValue(elems)
}

// HLEN key
func cmdHLen(ctx *Context, args []string) resp.Value {
	n, err := ctx.Store.HLen(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(n))
}

// HEXISTS key field
func cmdHExists(ctx *Context, args []string) resp.Value {
	ok, err := ctx.Store.HExists(args[0], args[1])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if ok {
		return resp.IntegerValue(1)
	}
	return resp.IntegerValue(0)
}

// HKEYS key
func cmdHKeys(ctx *Context, args []string) resp.Value {
	keys, err := ctx.Store.HKeys(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(keys)
}

// HVALS key
func cmdHVals(ctx *Context, args []string) resp.Value {
	vals, err := ctx.Store.HVals(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(vals)
}
