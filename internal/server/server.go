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

	Store       *store.Store
	Disp        *command.Dispatcher
	PubSub      *pubsub.Broker
	AOF         *persistence.AOF // nil if AOF persistence is disabled
	Master      *replication.Master
	ReadOnly    bool
	RequirePass string

	rdbPath  string
	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{}
	closed   bool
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
		conns:   make(map[net.Conn]struct{}),
		stopCh:  make(chan struct{}),
	}
}

// Addr returns the listener's bound address, or the configured addr if
// not yet listening.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil {
		return s.listener.Addr().String()
	}
	return s.addr
}

// ListenAndServe binds the TCP port and runs the accept loop until
// Shutdown is called. Blocks until the listener closes.
func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		ln.Close()
		return nil
	}
	s.listener = ln
	s.mu.Unlock()

	log.Printf("server: listening on %s", ln.Addr().String())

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

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		c := newClient(conn, s)
		go func() {
			defer s.wg.Done()
			c.handle()
		}()
	}
}

func (s *Server) untrackConn(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
	s.mu.Unlock()
}

// Shutdown closes the listener and all active client connections, then
// waits for all client goroutines to exit.
func (s *Server) Shutdown() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		close(s.stopCh)
		if s.listener != nil {
			_ = s.listener.Close()
		}
		for conn := range s.conns {
			_ = conn.Close()
		}
	}
	s.mu.Unlock()

	s.wg.Wait()
}

// Propagate fans a successful write command out to the AOF (if enabled)
// and connected replicas (if this server is a replication master).
func (s *Server) Propagate(name string, args []string) {
	if s.AOF != nil {
		if err := s.AOF.Append(name, args); err != nil {
			log.Printf("server: AOF append failed: %v", err)
		}
	}
	if s.Master != nil {
		s.Master.Propagate(name, args)
	}
}
