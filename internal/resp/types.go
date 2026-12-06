// Package resp implements the RESP (REdis Serialization Protocol) used by
// Redis and Redis-compatible clients/servers to communicate over TCP.
//
// RESP has five core types, each identified by its first byte:
//   - Simple String   e.g. "+OK\r\n"
//   - Error           e.g. "-ERR unknown command\r\n"
//     :  Integer         e.g. ":1000\r\n"
//     $  Bulk String     e.g. "$5\r\nhello\r\n" (or "$-1\r\n" for null)
//   - Array           e.g. "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n" (or "*-1\r\n" for null)
//
// Client requests are always sent as an Array of Bulk Strings (the command
// name plus its arguments). Server replies can be any of the five types.
package resp

import "fmt"

// Type identifies which of the five RESP wire types a Value represents.
type Type byte

const (
	SimpleString Type = '+'
	Error        Type = '-'
	Integer      Type = ':'
	BulkString   Type = '$'
	Array        Type = '*'
)

// Value is a single RESP value. Only the fields relevant to Type are
// meaningful — e.g. for a BulkString, Str and IsNull matter; for an Array,
// Elems and IsNull matter.
type Value struct {
	Type   Type
	Str    string  // SimpleString, Error, BulkString payload
	Num    int64   // Integer payload
	Elems  []Value // Array payload
	IsNull bool    // true for null bulk string ($-1) or null array (*-1)
}

// --- Constructors -----------------------------------------------------

func SimpleStringValue(s string) Value {
	return Value{Type: SimpleString, Str: s}
}

func ErrorValue(msg string) Value {
	return Value{Type: Error, Str: msg}
}

// Errorf is a convenience wrapper for building formatted error values.
func Errorf(format string, args ...interface{}) Value {
	return ErrorValue(fmt.Sprintf(format, args...))
}

func IntegerValue(n int64) Value {
	return Value{Type: Integer, Num: n}
}

func BulkStringValue(s string) Value {
	return Value{Type: BulkString, Str: s}
}

// NullBulk represents a missing value, e.g. GET on a key that doesn't exist.
func NullBulk() Value {
	return Value{Type: BulkString, IsNull: true}
}

func ArrayValue(elems []Value) Value {
	return Value{Type: Array, Elems: elems}
}

// NullArray represents e.g. a BLPOP timeout — a null array reply (*-1),
// distinct from an empty array (*0).
func NullArray() Value {
	return Value{Type: Array, IsNull: true}
}

// --- Helpers ------------------------------------------------------------

// IsNil reports whether this value is a null bulk string or null array.
func (v Value) IsNil() bool {
	return v.IsNull
}

// AsStrings extracts a client command's arguments as plain strings.
// Client requests always arrive as an Array of BulkStrings — this converts
// that into a normal []string for command dispatch to work with.
func (v Value) AsStrings() ([]string, error) {
	if v.Type != Array {
		return nil, fmt.Errorf("expected array, got type %q", string(v.Type))
	}
	out := make([]string, 0, len(v.Elems))
	for i, e := range v.Elems {
		if e.Type != BulkString || e.IsNull {
			return nil, fmt.Errorf("expected bulk string at index %d, got type %q", i, string(e.Type))
		}
		out = append(out, e.Str)
	}
	return out, nil
}
