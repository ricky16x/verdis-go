package resp

import (
	"bufio"
	"fmt"
	"io"
	"strings"
)

// Writer serializes Values to the RESP wire format. Used both for sending
// replies to clients and for a replica forwarding acknowledgements back
// to its master.
type Writer struct {
	bw *bufio.Writer
}

func NewWriter(w io.Writer) *Writer {
	return &Writer{bw: bufio.NewWriter(w)}
}

// Write serializes v and flushes it immediately. For hot paths sending
// many values in a row (e.g. replication streaming), prefer WriteNoFlush
// + an explicit Flush() at the end of the batch.
func (w *Writer) Write(v Value) error {
	if err := w.WriteNoFlush(v); err != nil {
		return err
	}
	return w.bw.Flush()
}

// WriteNoFlush serializes v into the buffer without flushing to the
// underlying connection yet.
func (w *Writer) WriteNoFlush(v Value) error {
	switch v.Type {
	case SimpleString:
		_, err := fmt.Fprintf(w.bw, "+%s\r\n", sanitizeLine(v.Str))
		return err

	case Error:
		_, err := fmt.Fprintf(w.bw, "-%s\r\n", sanitizeLine(v.Str))
		return err

	case Integer:
		_, err := fmt.Fprintf(w.bw, ":%d\r\n", v.Num)
		return err

	case BulkString:
		if v.IsNull {
			_, err := w.bw.WriteString("$-1\r\n")
			return err
		}
		_, err := fmt.Fprintf(w.bw, "$%d\r\n%s\r\n", len(v.Str), v.Str)
		return err

	case Array:
		if v.IsNull {
			_, err := w.bw.WriteString("*-1\r\n")
			return err
		}
		if _, err := fmt.Fprintf(w.bw, "*%d\r\n", len(v.Elems)); err != nil {
			return err
		}
		for _, e := range v.Elems {
			if err := w.WriteNoFlush(e); err != nil {
				return err
			}
		}
		return nil

	default:
		return fmt.Errorf("resp: unknown value type %q", string(v.Type))
	}
}

func (w *Writer) Flush() error {
	return w.bw.Flush()
}

func sanitizeLine(s string) string {
	return strings.NewReplacer("\r", " ", "\n", " ").Replace(s)
}

// --- Convenience helpers -------------------------------------------------

func (w *Writer) WriteSimpleString(s string) error { return w.Write(SimpleStringValue(s)) }
func (w *Writer) WriteError(msg string) error      { return w.Write(ErrorValue(msg)) }
func (w *Writer) WriteInteger(n int64) error       { return w.Write(IntegerValue(n)) }
func (w *Writer) WriteBulkString(s string) error   { return w.Write(BulkStringValue(s)) }
func (w *Writer) WriteNullBulk() error             { return w.Write(NullBulk()) }
func (w *Writer) WriteArray(elems []Value) error   { return w.Write(ArrayValue(elems)) }
func (w *Writer) WriteNullArray() error            { return w.Write(NullArray()) }
