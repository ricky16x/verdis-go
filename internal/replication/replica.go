package replication

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/persistence"
	"verdis-go/internal/resp"
)

// Replica connects to a master and keeps local store state in sync.
type Replica struct {
	masterAddr   string
	authPass     string
	disp         *command.Dispatcher
	ctx          *command.Context
	onFullResync func()

	masterReplID string
	lastOffset   int64
	stopCtx      context.Context
	stopCancel   context.CancelFunc
	stopCh       chan struct{}
	doneCh       chan struct{}
}

// NewReplica creates a Replica that will connect to masterAddr and apply
// incoming commands via disp/ctx.
func NewReplica(masterAddr string, disp *command.Dispatcher, ctx *command.Context) (*Replica, error) {
	// The master decides when keys expire and sends a DEL; see SetPassiveExpiry.
	ctx.Store.SetPassiveExpiry(true)
	ctx.Replaying = true
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &Replica{
		masterAddr:   masterAddr,
		disp:         disp,
		ctx:          ctx,
		masterReplID: "?",
		lastOffset:   -1,
		stopCtx:      stopCtx,
		stopCancel:   stopCancel,
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}, nil
}

// SetAuthPassword configures an optional AUTH password sent before PSYNC.
func (r *Replica) SetAuthPassword(pass string) {
	r.authPass = pass
}

// SetOnFullResync registers a callback invoked after a full-resync RDB
// snapshot is loaded (e.g. to reset/rewrite the replica's AOF).
func (r *Replica) SetOnFullResync(fn func()) {
	r.onFullResync = fn
}

// Start begins the connect-sync-stream loop in a background goroutine.
func (r *Replica) Start() {
	go r.runLoop()
}

func (r *Replica) Stop() {
	r.stopCancel()
	close(r.stopCh)
	<-r.doneCh
}

func (r *Replica) runLoop() {
	defer close(r.doneCh)

	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for {
		select {
		case <-r.stopCh:
			return
		default:
		}

		synced, err := r.connectAndSync()
		if synced {
			backoff = time.Second
		}
		if err != nil {
			log.Printf("replication: connection to master %s failed: %v (retrying in %s)", r.masterAddr, err, backoff)
			select {
			case <-time.After(backoff):
			case <-r.stopCh:
				return
			}
			if !synced {
				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}
			continue
		}
	}
}

func (r *Replica) connectAndSync() (synced bool, err error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(r.stopCtx, "tcp", r.masterAddr)
	if err != nil {
		return false, fmt.Errorf("dialing master: %w", err)
	}
	stopWatch := context.AfterFunc(r.stopCtx, func() { _ = conn.Close() })
	defer func() {
		stopWatch()
		_ = conn.Close()
	}()

	reader := resp.NewReader(conn)
	writer := resp.NewWriter(conn)

	if r.authPass != "" {
		authReq := resp.ArrayValue([]resp.Value{
			resp.BulkStringValue("AUTH"),
			resp.BulkStringValue(r.authPass),
		})
		if err := writer.Write(authReq); err != nil {
			return false, fmt.Errorf("sending AUTH: %w", err)
		}
		authReply, err := reader.Read()
		if err != nil {
			return false, fmt.Errorf("reading AUTH reply: %w", err)
		}
		if authReply.Type == resp.Error {
			return false, fmt.Errorf("AUTH failed: %s", authReply.Str)
		}
	}

	newReplID, newOffset, rdbPath, err := performHandshake(reader, writer, r.masterReplID, r.lastOffset)
	if err != nil {
		return false, fmt.Errorf("sync handshake: %w", err)
	}
	if rdbPath != "" {
		defer os.Remove(rdbPath)
		// Until the snapshot is fully loaded the old position is meaningless;
		// keeping it would let a failed load "resume" on a partial dataset.
		r.masterReplID = "?"
		r.lastOffset = -1
		r.ctx.Store.Flush()
		loadCtx := &command.Context{Store: r.ctx.Store, PubSub: r.ctx.PubSub, Propagate: nil}
		n, err := persistence.LoadRDB(rdbPath, r.disp, loadCtx)
		if err != nil {
			return false, fmt.Errorf("loading full-sync snapshot: %w", err)
		}
		if r.onFullResync != nil {
			r.onFullResync()
		}
		log.Printf("replication: FULL resync with master %s (id=%s) — loaded %d entries from snapshot, now at offset %d", r.masterAddr, newReplID, n, newOffset)
	} else {
		log.Printf("replication: PARTIAL resync with master %s (id=%s) — resumed from offset %d", r.masterAddr, newReplID, newOffset)
	}
	r.masterReplID = newReplID
	r.lastOffset = newOffset
	synced = true

	applyDone := make(chan error, 1)
	go func() {
		applyDone <- r.streamLoop(reader)
	}()

	select {
	case err := <-applyDone:
		return synced, err
	case <-r.stopCh:
		_ = conn.Close()
		<-applyDone
		return synced, nil
	}
}

func (r *Replica) streamLoop(reader *resp.Reader) error {
	for {
		before := reader.BytesRead()
		val, err := reader.Read()
		if err != nil {
			return fmt.Errorf("reading from master stream: %w", err)
		}
		consumed := reader.BytesRead() - before

		argv, err := val.AsStrings()
		if err != nil {
			return fmt.Errorf("malformed command from master: %w", err)
		}
		if len(argv) == 0 {
			r.lastOffset += consumed
			continue
		}

		reply := r.disp.Dispatch(r.ctx, argv)
		if reply.Type == resp.Error {
			log.Printf("replication: command from master failed to apply locally: %v -> %s", argv, reply.Str)
		}
		r.lastOffset += consumed
	}
}
