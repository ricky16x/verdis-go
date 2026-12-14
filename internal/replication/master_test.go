package replication

import (
	"net"
	"testing"
	"time"

	"verdis-go/internal/resp"
	"verdis-go/internal/store"
)

// Writes made while a replica is still receiving its snapshot must queue up
// rather than get it disconnected.
func TestReplicaSurvivesWriteBurstDuringSync(t *testing.T) {
	m := NewMaster(store.New(), 1024)
	server, client := net.Pipe()
	defer client.Close()

	m.mu.Lock()
	h, detach := m.attachLocked(server, false)
	m.mu.Unlock()
	defer detach()

	const n = 5000
	for i := 0; i < n; i++ {
		m.Propagate("INCR", []string{"k"})
	}
	if m.ReplicaCount() != 1 {
		t.Fatal("replica was disconnected during sync")
	}

	h.start()
	_ = client.SetReadDeadline(time.Now().Add(10 * time.Second))
	r := resp.NewReader(client)
	for i := 0; i < n; i++ {
		if _, err := r.Read(); err != nil {
			t.Fatalf("command %d: %v", i, err)
		}
	}
}
