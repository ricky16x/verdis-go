package replication

import (
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/persistence"
	"verdis-go/internal/resp"
)

// Replica connects to a master and keeps local store state in sync:
// first via a full sync (receiving and loading an RDB-style snapshot),
// then by continuously applying the live stream of write commands the
// master propagates. On disconnect, it retries and attempts a partial
// resync using its last known offset before falling back to a full
// resync.
type Replica struct {
	masterAddr string
	disp       *command.Dispatcher
	ctx        *command.Context // ctx.Propagate must be nil — a replica
	// must never re-propagate commands it
	// received from its own master as if
	// they were locally originated writes

	lastOffset int64
	stopCh     chan struct{}
	doneCh     chan struct{}
}

// NewReplica creates a Replica that will connect to masterAddr and apply
// incoming commands via disp/ctx.
func NewReplica(masterAddr string, disp *command.Dispatcher, ctx *command.Context) (*Replica, error) {
	if ctx.Propagate != nil {
		return nil, fmt.Errorf("replication: replica Context must have a nil Propagate")
	}
	return &Replica{
		masterAddr: masterAddr,
		disp:       disp,
		ctx:        ctx,
		lastOffset: -1, // -1 means "never synced" — triggers full resync on first connect
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}, nil
}

// Start begins the connect-sync-stream loop in a background goroutine.
// It runs until Stop is called, automatically reconnecting on any
// disconnect.
func (r *Replica) Start() {
	go r.runLoop()
}

func (r *Replica) Stop() {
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

		if err := r.connectAndSync(); err != nil {
			log.Printf("replication: connection to master %s failed: %v (retrying in %s)", r.masterAddr, err, backoff)
			select {
			case <-time.After(backoff):
			case <-r.stopCh:
				return
			}
			// Exponential backoff, capped — avoids hammering a master
			// that's down for an extended period, while still
			// reconnecting quickly for a brief blip.
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			continue
		}

		// connectAndSync only returns nil if the connection was cleanly
		// lost after a successful sync (not on Stop) — reset backoff
		// since the master was reachable, and try again promptly.
		backoff = time.Second
	}
}

// connectAndSync performs one full connection attempt: dial, request
// sync (partial if we have a prior offset, otherwise full), apply any
// full-sync snapshot, then stream and apply live commands until the
// connection drops or Stop is called.
func (r *Replica) connectAndSync() error {
	conn, err := net.Dial("tcp", r.masterAddr)
	if err != nil {
		return fmt.Errorf("dialing master: %w", err)
	}
	defer conn.Close()

	reader := resp.NewReader(conn)
	writer := resp.NewWriter(conn)

	newOffset, rdbPath, err := performHandshake(reader, writer, r.lastOffset)
	if err != nil {
		return fmt.Errorf("sync handshake: %w", err)
	}
	if rdbPath != "" {
		defer os.Remove(rdbPath)
		n, err := persistence.LoadRDB(rdbPath, r.disp, r.ctx)
		if err != nil {
			return fmt.Errorf("loading full-sync snapshot: %w", err)
		}
		log.Printf("replication: FULL resync with master %s — loaded %d entries from snapshot, now at offset %d", r.masterAddr, n, newOffset)
	} else {
		log.Printf("replication: PARTIAL resync with master %s — resumed from offset %d, now at offset %d", r.masterAddr, r.lastOffset, newOffset)
	}
	r.lastOffset = newOffset

	// Stream and apply commands until disconnect or Stop.
	applyDone := make(chan error, 1)
	go func() {
		applyDone <- r.streamLoop(reader)
	}()

	select {
	case err := <-applyDone:
		return err // connection dropped or a stream error occurred
	case <-r.stopCh:
		return nil // clean shutdown requested; runLoop will exit next iteration
	}
}

// streamLoop reads commands the master propagates and applies each one
// to local store state via the dispatcher, tracking how many bytes of
// stream we've consumed so lastOffset stays accurate for future partial
// resyncs.
func (r *Replica) streamLoop(reader *resp.Reader) error {
	for {
		val, err := reader.Read()
		if err != nil {
			return fmt.Errorf("reading from master stream: %w", err)
		}
		argv, err := val.AsStrings()
		if err != nil {
			return fmt.Errorf("malformed command from master: %w", err)
		}
		if len(argv) == 0 {
			continue
		}

		reply := r.disp.Dispatch(r.ctx, argv)
		if reply.Type == resp.Error {
			// A command the master already successfully applied should
			// not fail here — if it does, replica state has diverged
			// from the master's, which is a serious bug worth surfacing
			// loudly (log it) rather than silently ignoring and letting
			// the two datasets drift further apart.
			log.Printf("replication: command from master failed to apply locally: %v -> %s", argv, reply.Str)
		}

		// Track consumed offset. In a fuller implementation this would
		// be computed from the exact byte length of the encoded command
		// as read off the wire; approximating via re-encoding here
		// keeps the replica's offset bookkeeping self-contained without
		// needing the reader to expose raw byte counts.
		r.lastOffset += int64(len(encodeRESP(val)))
	}
}
