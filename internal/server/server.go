// Package server implements the TCP listener and per-connection
// handling that turns the store/command/pubsub/persistence/replication
// packages into an actual running Redis-compatible server.
package server

import (
	"log"
	"net"
	"sync"

	"verdis-go/internal/command"
	"verdis-go/internal/persistence"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/replication"
	"verdis-go/internal/store"
)

// Server owns the TCP listener and all the shared state every
// connection needs access to.
type Server struct {
	addr string

	Store  *store.Store
	Disp   *command.Dispatcher
	PubSub *pubsub.Broker

	AOF *persistence.AOF // nil if AOF persistence is disabled

	// Master is non-nil if this server accepts replica connections
	// (i.e. it's acting as a replication master). A server can be both
	// "has an AOF" and "is a master" simultaneously — persistence and
	// replication are independent, same as real Redis.
	Master *replication.Master

	rdbPath  string // where full-resync snapshots are staged
	listener net.Listener
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// New creates a Server bound to addr with the given dependencies wired
// in. AOF and Master may both be nil.
func New(addr string, s *store.Store, disp *command.Dispatcher, ps *pubsub.Broker, aof *persistence.AOF, master *replication.Master, rdbPath string) *Server {
	return &Server{
		addr:    addr,
		Store:   s,
		Disp:    disp,
		PubSub:  ps,
		AOF:     aof,
		Master:  master,
		rdbPath: rdbPath,
		stopCh:  make(chan struct{}),
	}
}

// ListenAndServe binds the TCP port and runs the accept loop until
// Shutdown is called. Blocks until the listener closes.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.listener = ln
	log.Printf("server: listening on %s", s.addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-s.stopCh:
				return nil
			default:
				log.Printf("server: accept error: %v", err)
				continue
			}
		}

		s.wg.Add(1)
		c := newClient(conn, s)
		go func() {
			defer s.wg.Done()
			c.handle()
		}()
	}
}

// Shutdown closes the listener (causing ListenAndServe to return) and
// waits for all in-flight client connections to finish their current
// operation and exit.
func (s *Server) Shutdown() {
	close(s.stopCh)
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
}

// propagate is wired into every client's command.Context.Propagate. It
// fans a successful write command out to whichever durability/
// replication mechanisms are enabled: the AOF (if persistence is on)
// and connected replicas (if this server is a replication master).
// Either or both may be nil/disabled independently.
func (s *Server) propagate(name string, args []string) {
	if s.AOF != nil {
		if err := s.AOF.Append(name, args); err != nil {
			log.Printf("server: AOF append failed: %v", err)
		}
	}
	if s.Master != nil {
		s.Master.Propagate(name, args)
	}
}
