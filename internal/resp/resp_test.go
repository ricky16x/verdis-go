package resp

import (
	"bytes"
	"strings"
	"testing"
)

func TestReaderBounds(t *testing.T) {
	cases := []struct {
		name  string
		input string
	}{
		{"huge bulk", "$99999999999\r\n"},
		{"huge array", "*999999999\r\n"},
		{"deep nesting", strings.Repeat("*1\r\n", 40) + "$1\r\na\r\n"},
		{"long line", "+" + strings.Repeat("a", 70*1024) + "\r\n"},
		{"bad bulk terminator", "$3\r\nabcXX"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := NewReader(strings.NewReader(tc.input))
			if _, err := r.Read(); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestReaderEmptyLinesAndBytesRead(t *testing.T) {
	input := "\r\n\r\n*1\r\n$4\r\nPING\r\n"
	r := NewReader(strings.NewReader(input))
	v, err := r.Read()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	args, err := v.AsStrings()
	if err != nil || len(args) != 1 || args[0] != "PING" {
		t.Fatalf("unexpected args: %v, err=%v", args, err)
	}
	if r.BytesRead() != int64(len(input)) {
		t.Fatalf("expected BytesRead=%d, got %d", len(input), r.BytesRead())
	}
}

func TestWriterSanitizesNewlines(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	if err := w.WriteError("ERR bad\r\n+OK"); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteSimpleString("OK\r\ninjected"); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if strings.Contains(out, "bad\r\n+OK") || strings.Contains(out, "OK\r\ninjected") {
		t.Fatalf("expected CRLF to be sanitized, got %q", out)
	}
}
