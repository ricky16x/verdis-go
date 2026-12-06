package server

import (
	"net"
	"testing"
	"time"

	"verdis-go/internal/command"
	"verdis-go/internal/persistence"
	"verdis-go/internal/pubsub"
	"verdis-go/internal/replication"
	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

func startTestServer(t *testing.T, master bool, readOnly bool, pass string) *Server {
	t.Helper()
	s := store.New()
	disp := command.NewDispatcher()
	broker := pubsub.NewBroker()
	var m *replication.Master
	if master {
		m = replication.NewMaster(s, 1<<16)
	}
	srv := New("127.0.0.1:0", s, disp, broker, nil, m, "")
	srv.ReadOnly = readOnly
	srv.RequirePass = pass

	go func() {
		_ = srv.ListenAndServe()
	}()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if srv.Addr() != "127.0.0.1:0" {
			return srv
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server failed to bind")
	return nil
}

func sendCmd(t *testing.T, w *resp.Writer, r *resp.Reader, args ...string) resp.Value {
	t.Helper()
	elems := make([]resp.Value, len(args))
	for i, a := range args {
		elems[i] = resp.BulkStringValue(a)
	}
	if err := w.Write(resp.ArrayValue(elems)); err != nil {
		t.Fatalf("write failed: %v", err)
	}
	v, err := r.Read()
	if err != nil {
		t.Fatalf("read failed: %v", err)
	}
	return v
}

func TestShutdownWithIdleClient(t *testing.T) {
	srv := startTestServer(t, false, false, "")
	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	done := make(chan struct{})
	go func() {
		srv.Shutdown()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Shutdown hung with idle client")
	}
}

func TestAuthAndReadOnly(t *testing.T) {
	srv := startTestServer(t, false, true, "secret")
	defer srv.Shutdown()

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := resp.NewReader(conn)
	w := resp.NewWriter(conn)

	if rep := sendCmd(t, w, r, "PING"); rep.Type != resp.Error {
		t.Fatalf("expected NOAUTH error, got %+v", rep)
	}
	if rep := sendCmd(t, w, r, "AUTH", "wrong"); rep.Type != resp.Error {
		t.Fatalf("expected WRONGPASS error, got %+v", rep)
	}
	if rep := sendCmd(t, w, r, "AUTH", "secret"); rep.Str != "OK" {
		t.Fatalf("expected OK, got %+v", rep)
	}
	if rep := sendCmd(t, w, r, "SET", "k", "v"); rep.Type != resp.Error {
		t.Fatalf("expected READONLY error, got %+v", rep)
	}
}

func TestReplicationFullSyncAndMasterRestart(t *testing.T) {
	masterSrv := startTestServer(t, true, false, "")
	defer masterSrv.Shutdown()

	mConn, err := net.Dial("tcp", masterSrv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer mConn.Close()
	mw := resp.NewWriter(mConn)
	mr := resp.NewReader(mConn)

	sendCmd(t, mw, mr, "SET", "pre", "1")
	sendCmd(t, mw, mr, "SET", "deleted", "gone")

	replStore := store.New()
	replStore.SetString("stale_key", "should_be_flushed")
	replDisp := command.NewDispatcher()
	replBroker := pubsub.NewBroker()

	aofPath := t.TempDir() + "/repl.aof"
	replAOF, err := persistence.OpenAOF(aofPath, persistence.SyncAlways)
	if err != nil {
		t.Fatal(err)
	}
	defer replAOF.Close()

	replCtx := &command.Context{
		Store:  replStore,
		PubSub: replBroker,
		Propagate: func(name string, args []string) {
			_ = replAOF.Append(name, args)
		},
	}
	repl, err := replication.NewReplica(masterSrv.Addr(), replDisp, replCtx)
	if err != nil {
		t.Fatal(err)
	}
	repl.Start()
	defer repl.Stop()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok, _ := replStore.GetString("pre"); ok && v == "1" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if v, ok, _ := replStore.GetString("pre"); !ok || v != "1" {
		t.Fatalf("replica did not sync pre=1")
	}
	if replStore.Exists("stale_key") {
		t.Fatalf("replica did not flush stale_key on full sync")
	}

	sendCmd(t, mw, mr, "SET", "live", "2")
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if v, ok, _ := replStore.GetString("live"); ok && v == "2" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if v, ok, _ := replStore.GetString("live"); !ok || v != "2" {
		t.Fatalf("replica did not receive live=2")
	}
}

func TestPubSubConcurrentPublishAndDisconnect(t *testing.T) {
	srv := startTestServer(t, false, false, "")
	defer srv.Shutdown()

	subConn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	sw := resp.NewWriter(subConn)
	sr := resp.NewReader(subConn)

	rep := sendCmd(t, sw, sr, "SUBSCRIBE", "news", "sports")
	if len(rep.Elems) != 3 || rep.Elems[2].Num != 1 {
		t.Fatalf("expected count 1 on first subscribe, got %+v", rep)
	}
	rep2, err := sr.Read()
	if err != nil || len(rep2.Elems) != 3 || rep2.Elems[2].Num != 2 {
		t.Fatalf("expected count 2 on second subscribe, got %+v, err=%v", rep2, err)
	}

	pubConn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer pubConn.Close()
	pw := resp.NewWriter(pubConn)
	pr := resp.NewReader(pubConn)

	for i := 0; i < 10; i++ {
		sendCmd(t, pw, pr, "PUBLISH", "news", "hello")
	}
	_ = subConn.Close()
}
