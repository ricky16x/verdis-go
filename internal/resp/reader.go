package resp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

const (
	defaultMaxLineLen  = 64 * 1024        // 64 KiB
	defaultMaxBulkLen  = 64 * 1024 * 1024 // 64 MiB
	defaultMaxArrayLen = 1024 * 1024      // 1M elements
	defaultMaxDepth    = 32
)

// Reader parses RESP values off a stream. It's used both for reading
// client commands (server side) and for reading a master's replies
// (replica side) — the wire format is identical in both directions.
type Reader struct {
	br          *bufio.Reader
	bytesRead   int64
	maxLineLen  int
	maxBulkLen  int
	maxArrayLen int
	maxDepth    int
}

func NewReader(r io.Reader) *Reader {
	return &Reader{
		br:          bufio.NewReader(r),
		maxLineLen:  defaultMaxLineLen,
		maxBulkLen:  defaultMaxBulkLen,
		maxArrayLen: defaultMaxArrayLen,
		maxDepth:    defaultMaxDepth,
	}
}

// DefaultMaxBulkLen is the bulk string limit a new Reader starts with.
const DefaultMaxBulkLen = defaultMaxBulkLen

// SetMaxBulkLen changes the largest bulk string Read accepts. A replica
// raises it while receiving a full-sync snapshot, which is one bulk string
// holding the master's whole dataset.
func (r *Reader) SetMaxBulkLen(n int) {
	r.maxBulkLen = n
}

// BytesRead returns the exact number of bytes consumed from the stream
// by completed Read calls.
func (r *Reader) BytesRead() int64 {
	return r.bytesRead
}

// Read parses and returns the next complete RESP value from the stream.
// It blocks until a full value has been read or an error/EOF occurs.
func (r *Reader) Read() (Value, error) {
	return r.readValue(0)
}

func (r *Reader) readValue(depth int) (Value, error) {
	if depth >= r.maxDepth {
		return Value{}, fmt.Errorf("resp: nesting depth %d exceeds maximum %d", depth, r.maxDepth)
	}

	var line string
	for {
		var err error
		line, err = r.readLine()
		if err != nil {
			return Value{}, err
		}
		if len(strings.TrimSpace(line)) == 0 {
			if depth == 0 {
				// Ignore empty or whitespace-only lines at top level.
				continue
			}
			return Value{}, fmt.Errorf("resp: empty line where type byte expected")
		}
		break
	}

	typeByte := Type(line[0])
	body := line[1:]

	switch typeByte {
	case SimpleString:
		return SimpleStringValue(body), nil

	case Error:
		return ErrorValue(body), nil

	case Integer:
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return Value{}, fmt.Errorf("resp: invalid integer %q: %w", body, err)
		}
		return IntegerValue(n), nil

	case BulkString:
		return r.readBulkString(body)

	case Array:
		return r.readArray(body, depth)

	default:
		// Not a typed RESP line — this happens with "inline commands"
		// (plain text like "PING\r\n" instead of a proper array), which
		// real Redis also supports for telnet-style debugging. Treat the
		// whole line as a space-separated command.
		return inlineCommand(line), nil
	}
}

func (r *Reader) readBulkString(lengthField string) (Value, error) {
	n, err := strconv.Atoi(lengthField)
	if err != nil {
		return Value{}, fmt.Errorf("resp: invalid bulk string length %q: %w", lengthField, err)
	}
	if n == -1 {
		return NullBulk(), nil
	}
	if n < 0 {
		return Value{}, fmt.Errorf("resp: negative bulk string length %d", n)
	}
	if n > r.maxBulkLen {
		return Value{}, fmt.Errorf("resp: bulk string length %d exceeds maximum %d", n, r.maxBulkLen)
	}

	// Grow the buffer as data actually arrives, so a malformed header like
	// "$67108864\r\n" followed by EOF doesn't allocate 64 MiB upfront.
	const chunkSize = 64 * 1024
	data := make([]byte, 0, min(n, chunkSize))
	for len(data) < n {
		have := len(data)
		data = append(data, make([]byte, min(n-have, max(have, chunkSize)))...)
		nr, err := io.ReadFull(r.br, data[have:])
		r.bytesRead += int64(nr)
		if err != nil {
			return Value{}, fmt.Errorf("resp: reading bulk string body: %w", err)
		}
	}

	var crlf [2]byte
	nr, err := io.ReadFull(r.br, crlf[:])
	r.bytesRead += int64(nr)
	if err != nil {
		return Value{}, fmt.Errorf("resp: reading bulk string terminator: %w", err)
	}
	if crlf[0] != '\r' || crlf[1] != '\n' {
		return Value{}, fmt.Errorf("resp: invalid bulk string terminator %q", string(crlf[:]))
	}
	return BulkStringValue(string(data)), nil
}

func (r *Reader) readArray(countField string, depth int) (Value, error) {
	n, err := strconv.Atoi(countField)
	if err != nil {
		return Value{}, fmt.Errorf("resp: invalid array length %q: %w", countField, err)
	}
	if n == -1 {
		return NullArray(), nil
	}
	if n < 0 {
		return Value{}, fmt.Errorf("resp: negative array length %d", n)
	}
	if n > r.maxArrayLen {
		return Value{}, fmt.Errorf("resp: array length %d exceeds maximum %d", n, r.maxArrayLen)
	}

	initCap := n
	if initCap > 1024 {
		initCap = 1024
	}
	elems := make([]Value, 0, initCap)
	for i := 0; i < n; i++ {
		v, err := r.readValue(depth + 1)
		if err != nil {
			return Value{}, fmt.Errorf("resp: reading array element %d: %w", i, err)
		}
		elems = append(elems, v)
	}
	return ArrayValue(elems), nil
}

// readLine reads until \n (bounded by maxLineLen) and returns the line
// with trailing \r\n (or \n) stripped.
func (r *Reader) readLine() (string, error) {
	var buf []byte
	for {
		frag, err := r.br.ReadSlice('\n')
		r.bytesRead += int64(len(frag))
		if len(buf)+len(frag) > r.maxLineLen {
			return "", fmt.Errorf("resp: line length exceeds maximum %d", r.maxLineLen)
		}
		if err == nil {
			var raw []byte
			if len(buf) == 0 {
				raw = frag
			} else {
				buf = append(buf, frag...)
				raw = buf
			}
			raw = bytes.TrimRight(raw, "\r\n")
			return string(raw), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			buf = append(buf, frag...)
			continue
		}
		if err == io.EOF && len(buf)+len(frag) > 0 {
			return "", io.ErrUnexpectedEOF
		}
		return "", err
	}
}

// inlineCommand handles the plain-text protocol variant, e.g. typing
// "PING" directly into a telnet session instead of sending a proper
// RESP array. Real Redis supports this for manual debugging.
func inlineCommand(line string) Value {
	fields := strings.Fields(line)
	elems := make([]Value, 0, len(fields))
	for _, f := range fields {
		elems = append(elems, BulkStringValue(f))
	}
	return ArrayValue(elems)
}
