package command

import (
	"verdis-go/internal/resp"
)

// SADD key member [member ...]
func cmdSAdd(ctx *Context, args []string) resp.Value {
	added, err := ctx.Store.SAdd(args[0], args[1:]...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(added))
}

// SREM key member [member ...]
func cmdSRem(ctx *Context, args []string) resp.Value {
	removed, err := ctx.Store.SRem(args[0], args[1:]...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if removed == 0 {
		ctx.skipPropagate()
	}
	return resp.IntegerValue(int64(removed))
}

// SISMEMBER key member
func cmdSIsMember(ctx *Context, args []string) resp.Value {
	ok, err := ctx.Store.SIsMember(args[0], args[1])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	if ok {
		return resp.IntegerValue(1)
	}
	return resp.IntegerValue(0)
}

// SMEMBERS key
func cmdSMembers(ctx *Context, args []string) resp.Value {
	members, err := ctx.Store.SMembers(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(members)
}

// SCARD key
func cmdSCard(ctx *Context, args []string) resp.Value {
	n, err := ctx.Store.SCard(args[0])
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return resp.IntegerValue(int64(n))
}

// SINTER key [key ...]
func cmdSInter(ctx *Context, args []string) resp.Value {
	members, err := ctx.Store.SInter(args...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(members)
}

// SUNION key [key ...]
func cmdSUnion(ctx *Context, args []string) resp.Value {
	members, err := ctx.Store.SUnion(args...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(members)
}

// SDIFF key [key ...]
func cmdSDiff(ctx *Context, args []string) resp.Value {
	members, err := ctx.Store.SDiff(args...)
	if err != nil {
		return wrongTypeOrErr(err)
	}
	return stringsToArray(members)
}
