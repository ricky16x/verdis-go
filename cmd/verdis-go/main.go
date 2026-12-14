// Command verdis-go starts a Redis-compatible server: TCP listener,
// RESP protocol, string/list/hash/set data types, TTL expiration,
// Pub/Sub, AOF + RDB persistence, and optional master-replica
// replication.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/expiry"
	"verdis-go/internal/persistence"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/replication"
	"verdis-go/internal/server"
	"verdis-go/internal/store"
)

func main() {
	// --- Flags -------------------------------------------------------
	// No YAML/config-file library is used here — this project has no
	// network access to the Go module proxy to pull in a third-party
	// parser, so configuration is standard-library flags only. This is
	// a deliberate, documented constraint, not an oversight; config.yaml
	// in the repo root exists as a human-readable reference for what a
	// real deployment's settings would look like, not something this
	// binary actually reads.
	addr := flag.String("addr", "127.0.0.1:6379", "TCP address to listen on")
	dataDir := flag.String("data-dir", "./data", "directory for AOF/RDB files")
	enableAOF := flag.Bool("aof", true, "enable append-only file persistence")
	aofSyncPolicy := flag.String("aof-fsync", "everysec", "AOF fsync policy: always|everysec|never")
	aofRewritePct := flag.Int("aof-rewrite-percentage", 100, "rewrite the AOF once it has grown by this percentage since the last rewrite (0 disables)")
	aofRewriteMin := flag.Int64("aof-rewrite-min-size", 64<<20, "never rewrite the AOF automatically below this many bytes")
	loadRDBOnStart := flag.Bool("load-rdb", true, "load data/dump.rdb on startup if present")
	asMaster := flag.Bool("master", false, "accept replica connections on this server")
	replicaOf := flag.String("replicaof", "", "address of a master to replicate from, e.g. 127.0.0.1:6379 (leave empty to run standalone)")
	requirePass := flag.String("requirepass", "", "optional password required via AUTH")
	expirySweep := flag.Duration("expiry-sweep", 100*time.Millisecond, "active expiration sweep interval")
	flag.Parse()

	if *asMaster && *replicaOf != "" {
		log.Fatalf("main: -master and -replicaof are mutually exclusive")
	}
	policy, err := parseSyncPolicy(*aofSyncPolicy)
	if err != nil {
		log.Fatalf("main: %v", err)
	}

	// Bind before touching the data directory. If another instance is already
	// running, we must fail here rather than load, snapshot over and truncate
	// the files it is using. Early clients wait in the accept backlog.
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("main: %v", err)
	}

	if err := os.MkdirAll(*dataDir, 0755); err != nil {
		log.Fatalf("main: creating data dir: %v", err)
	}
	dirLock, err := persistence.LockDataDir(*dataDir)
	if err != nil {
		log.Fatalf("main: %v", err)
	}
	defer dirLock.Close()
	persistence.RemoveTempFiles(*dataDir)
	aofPath := filepath.Join(*dataDir, "appendonly.aof")
	rdbPath := filepath.Join(*dataDir, "dump.rdb")

	// --- Core engine ---------------------------------------------------
	s := store.New()
	disp := command.NewDispatcher()
	broker := pubsub.NewBroker()

	// --- Load existing state before accepting any connections -----------
	bootstrapCtx := &command.Context{Store: s, PubSub: broker, Propagate: nil}

	if *loadRDBOnStart {
		n, err := persistence.LoadRDB(rdbPath, disp, bootstrapCtx)
		if err != nil {
			log.Fatalf("main: loading RDB: %v", err)
		}
		if n > 0 {
			log.Printf("main: loaded %d entries from %s", n, rdbPath)
		}
	}

	var aof *persistence.AOF
	if *enableAOF {
		n, err := persistence.ReplayAOF(aofPath, disp, bootstrapCtx)
		if err != nil {
			log.Fatalf("main: replaying AOF: %v", err)
		}
		if n > 0 {
			log.Printf("main: replayed %d commands from %s", n, aofPath)
		}

		aof, err = persistence.OpenAOF(aofPath, policy)
		if err != nil {
			log.Fatalf("main: opening AOF for writing: %v", err)
		}
		aof.StartRewriter(s, disp.WithWriteLock, *aofRewritePct, *aofRewriteMin)
	}

	var master *replication.Master
	if *asMaster {
		const backlogSize = 1 << 20 // 1MB
		master = replication.NewMaster(s, backlogSize)
		log.Printf("main: replication master enabled (id=%s)", master.ReplID())
	}

	srv := server.New(*addr, s, disp, broker, aof, master, rdbPath)
	srv.RequirePass = *requirePass
	srv.ReadOnly = *replicaOf != ""

	// --- Active expiration sweeper ---------------------------------------
	// Not run on a replica: only the master decides when a key is gone, and
	// says so with a DEL. Expired keys are hidden from reads meanwhile.
	stopBackground := func() {}
	if !srv.ReadOnly {
		s.SetOnExpire(func(key string) {
			srv.Propagate("DEL", []string{key})
		})
		sweeper := expiry.NewSweeper(s, *expirySweep)
		sweeper.SetGuard(disp.WithWriteLock)
		sweeper.Start()
		stopBackground = sweeper.Stop
	}

	if *replicaOf != "" {
		var replPropagate func(string, []string)
		if aof != nil {
			replPropagate = func(name string, args []string) {
				if err := aof.Append(name, args); err != nil {
					log.Printf("main: replica AOF append failed: %v", err)
				}
			}
		}
		replicaCtx := &command.Context{Store: s, PubSub: broker, Propagate: replPropagate}
		repl, err := replication.NewReplica(*replicaOf, disp, replicaCtx)
		if err != nil {
			log.Fatalf("main: setting up replica: %v", err)
		}
		if *requirePass != "" {
			repl.SetAuthPassword(*requirePass)
		}
		if aof != nil {
			repl.SetOnFullResync(func() {
				if err := aof.RewriteFromStore(s); err != nil {
					log.Printf("main: rewriting replica AOF after full resync failed: %v", err)
				}
			})
		}
		repl.Start()
		stopBackground = repl.Stop
		log.Printf("main: replicating from master at %s", *replicaOf)
	}

	// --- Run until interrupted -------------------------------------------
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-sigCh:
		log.Println("main: shutting down...")
	case err := <-errCh:
		if err != nil {
			log.Printf("main: server error: %v", err)
		}
	}

	// Stop everything that writes to the store or AOF before saving.
	srv.Shutdown()
	stopBackground()

	if aof != nil {
		// Make the AOF self-contained first. Otherwise a crash between saving
		// the RDB and truncating the AOF below would replay the old writes a
		// second time on top of the new snapshot.
		if err := aof.RewriteFromStore(s); err != nil {
			log.Printf("main: compacting AOF failed: %v", err)
		}
		if err := aof.Close(); err != nil {
			log.Printf("main: closing AOF: %v", err)
		}
	}

	// Take a final snapshot on graceful shutdown, and truncate the AOF so
	// the next startup does not replay old writes on top of the RDB.
	if err := persistence.SaveRDB(rdbPath, s); err != nil {
		log.Printf("main: final RDB save failed: %v", err)
	} else {
		log.Printf("main: saved final snapshot to %s", rdbPath)
		if aof != nil {
			if err := os.Truncate(aofPath, 0); err != nil {
				log.Printf("main: truncating AOF after RDB save failed: %v", err)
			}
		}
	}

	log.Println("main: shutdown complete")
}

func parseSyncPolicy(s string) (persistence.SyncPolicy, error) {
	switch s {
	case "always":
		return persistence.SyncAlways, nil
	case "everysec":
		return persistence.SyncEverySecond, nil
	case "never":
		return persistence.SyncNever, nil
	default:
		return 0, fmt.Errorf("invalid -aof-fsync %q: want always, everysec or never", s)
	}
}
