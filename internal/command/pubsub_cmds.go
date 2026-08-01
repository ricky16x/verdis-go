package command

import (
	"verdis-go/internal/resp"
)

// PUBLISH channel message — delivers message to every client currently
// subscribed to channel, returning the number of clients that received
// it. Actual delivery logic lives in internal/pubsub; this is just the
// RESP-facing wrapper.
func cmdPublish(ctx *Context, args []string) resp.Value {
	channel, message := args[0], args[1]
	receivers := ctx.PubSub.Publish(channel, message)
	return resp.IntegerValue(int64(receivers))
}
