package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Reader parses RESP values off a stream. It's used both for reading
// client commands (server side) and for reading a master's replies
// (replica side) — the wire format is identical in both directions.
type Reader struct {
	br *bufio.Reader
}

func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReader(r)}
}

// Read parses and returns the next complete RESP value from the stream.
// It blocks until a full value has been read or an error/EOF occurs.
func (r *Reader) Read() (Value, error) {
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, fmt.Errorf("resp: empty line where type byte expected")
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
		return r.readArray(body)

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

	buf := make([]byte, n+2) // +2 for trailing \r\n
	if _, err := io.ReadFull(r.br, buf); err != nil {
		return Value{}, fmt.Errorf("resp: reading bulk string body: %w", err)
	}
	return BulkStringValue(string(buf[:n])), nil
}

func (r *Reader) readArray(countField string) (Value, error) {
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

	elems := make([]Value, 0, n)
	for i := 0; i < n; i++ {
		v, err := r.Read()
		if err != nil {
			return Value{}, fmt.Errorf("resp: reading array element %d: %w", i, err)
		}
		elems = append(elems, v)
	}
	return ArrayValue(elems), nil
}

// readLine reads until \r\n and returns the line with the terminator
// stripped.
func (r *Reader) readLine() (string, error) {
	line, err := r.br.ReadString('\n')
	if err != nil {
		return "", err
	}
	// Strip trailing \r\n (or just \n if a client is misbehaving).
	line = strings.TrimRight(line, "\r\n")
	return line, nil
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