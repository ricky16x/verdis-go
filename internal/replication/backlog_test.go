package replication

import (
	"bytes"
	"testing"
)

func TestBacklogOversizedWritePreservesOffset(t *testing.T) {
	b := NewBacklog(16)
	payload := bytes.Repeat([]byte("a"), 40)
	b.Write(payload)

	if b.CurrentOffset() != 40 {
		t.Fatalf("expected CurrentOffset=40, got %d", b.CurrentOffset())
	}
	if _, ok := b.GetSince(0); ok {
		t.Fatalf("expected offset 0 to be evicted")
	}
	got, ok := b.GetSince(24)
	if !ok || len(got) != 16 {
		t.Fatalf("expected 16 bytes from offset 24, got ok=%v len=%d", ok, len(got))
	}
}
