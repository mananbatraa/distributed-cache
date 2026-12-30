// Package resp implements the subset of the Redis Serialization Protocol
// (RESP2) that dcache speaks: requests arrive as arrays of bulk strings (or
// as inline commands typed into telnet), and replies are simple strings,
// errors, integers, bulk strings, nulls and arrays.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
)

// Type is the RESP type marker of a value.
type Type byte

// RESP2 type markers.
const (
	SimpleString Type = '+'
	Error        Type = '-'
	Integer      Type = ':'
	BulkString   Type = '$'
	Array        Type = '*'
)

// Limits protect the server from hostile or broken clients.
const (
	MaxBulkLen   = 512 * 1024 * 1024 // same limit as Redis' proto-max-bulk-len
	MaxArrayLen  = 1024 * 1024
	MaxInlineLen = 64 * 1024
)

// ErrProtocol is wrapped by every malformed-input error.
var ErrProtocol = errors.New("protocol error")

func protoErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// Value is a decoded RESP value. Null bulk strings and null arrays have
// Null set.
type Value struct {
	Type  Type
	Str   []byte // SimpleString, Error, BulkString
	Int   int64  // Integer
	Array []Value
	Null  bool
}

// String renders a value for error messages and tests.
func (v Value) String() string {
	switch v.Type {
	case SimpleString, BulkString:
		if v.Null {
			return "(nil)"
		}
		return string(v.Str)
	case Error:
		return "ERR(" + string(v.Str) + ")"
	case Integer:
		return strconv.FormatInt(v.Int, 10)
	case Array:
		if v.Null {
			return "(nil array)"
		}
		s := "["
		for i, e := range v.Array {
			if i > 0 {
				s += " "
			}
			s += e.String()
		}
		return s + "]"
	}
	return "?"
}

// Reader decodes RESP values from a buffered stream.
type Reader struct {
	r *bufio.Reader
}

// NewReader wraps r. If r is already a *bufio.Reader it is used directly.
func NewReader(r io.Reader) *Reader {
	if br, ok := r.(*bufio.Reader); ok {
		return &Reader{r: br}
	}
	return &Reader{r: bufio.NewReaderSize(r, 32*1024)}
}

// Buffered reports how many bytes can be read without blocking. The server
// uses it to batch replies to pipelined requests into one flush.
func (r *Reader) Buffered() int { return r.r.Buffered() }

// AwaitInput blocks until more bytes arrive than are buffered already, without
// consuming any. It returns bufio.ErrBufferFull if there is no room for more. A
// read deadline on the connection ends it with that error and leaves the reader
// usable.
func (r *Reader) AwaitInput() error {
	_, err := r.r.Peek(r.r.Buffered() + 1)
	return err
}

// ReadCommand reads one client request and returns its arguments. It
// accepts both RESP arrays of bulk strings and inline commands
// ("SET k v\r\n"). Empty inline lines yield a nil slice and no error.
func (r *Reader) ReadCommand() ([][]byte, error) {
	b, err := r.r.Peek(1)
	if err != nil {
		return nil, err
	}
	if b[0] != byte(Array) {
		return r.readInline()
	}
	return r.readCommandArray()
}

// readCommandArray decodes "*N" followed by N bulk strings straight into
// an argument slice, without building intermediate Values. Each argument
// gets its own allocation because handlers may keep it (a SET value is
// stored as is).
func (r *Reader) readCommandArray() ([][]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	n, ok := parseLen(line[1:])
	if !ok || n < -1 || n > MaxArrayLen {
		return nil, protoErr("invalid array length %q", line[1:])
	}
	if n <= 0 {
		return nil, nil
	}
	args := make([][]byte, n)
	for i := range args {
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		if len(line) == 0 || line[0] != byte(BulkString) {
			return nil, protoErr("expected bulk string in command array")
		}
		size, ok := parseLen(line[1:])
		if !ok || size < 0 || size > MaxBulkLen {
			if ok && size == -1 {
				return nil, protoErr("expected bulk string in command array")
			}
			return nil, protoErr("invalid bulk length %q", line[1:])
		}
		if args[i], err = r.readBulkBody(size); err != nil {
			return nil, err
		}
	}
	return args, nil
}

// parseLen parses a RESP length: an optional minus sign and up to 18
// digits, so it cannot overflow.
func parseLen(b []byte) (int, bool) {
	neg := len(b) > 0 && b[0] == '-'
	if neg {
		b = b[1:]
	}
	if len(b) == 0 || len(b) > 18 {
		return 0, false
	}
	n := 0
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	if neg {
		n = -n
	}
	return n, true
}

// readBulkBody reads n bytes plus the CRLF that ends a bulk string.
func (r *Reader) readBulkBody(n int) ([]byte, error) {
	buf := make([]byte, n+2)
	if _, err := io.ReadFull(r.r, buf); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if buf[n] != '\r' || buf[n+1] != '\n' {
		return nil, protoErr("bulk string not terminated by CRLF")
	}
	return buf[:n:n], nil
}

func (r *Reader) readInline() ([][]byte, error) {
	line, err := r.readLine()
	if err != nil {
		return nil, err
	}
	return splitInline(line)
}

// splitInline splits an inline command on spaces, honouring double and
// single quotes the way redis-cli does for the common cases.
func splitInline(line []byte) ([][]byte, error) {
	var args [][]byte
	i := 0
	for i < len(line) {
		for i < len(line) && (line[i] == ' ' || line[i] == '\t') {
			i++
		}
		if i >= len(line) {
			break
		}
		var cur []byte
		switch line[i] {
		case '"', '\'':
			q := line[i]
			i++
			closed := false
			for i < len(line) {
				c := line[i]
				if c == '\\' && q == '"' && i+1 < len(line) {
					i++
					switch line[i] {
					case 'n':
						cur = append(cur, '\n')
					case 'r':
						cur = append(cur, '\r')
					case 't':
						cur = append(cur, '\t')
					default:
						cur = append(cur, line[i])
					}
					i++
					continue
				}
				if c == q {
					closed = true
					i++
					break
				}
				cur = append(cur, c)
				i++
			}
			if !closed {
				return nil, protoErr("unbalanced quotes in request")
			}
		default:
			for i < len(line) && line[i] != ' ' && line[i] != '\t' {
				cur = append(cur, line[i])
				i++
			}
		}
		if cur == nil {
			cur = []byte{}
		}
		args = append(args, cur)
	}
	return args, nil
}

// readLine reads up to CRLF, at most MaxInlineLen bytes (a bare LF is tolerated, like Redis inline
// parsing) and returns the line without the terminator. The result may
// point into the read buffer: it is only valid until the next read.
func (r *Reader) readLine() ([]byte, error) {
	const limit = MaxInlineLen
	line, err := r.r.ReadSlice('\n')
	if err == nil {
		if len(line) > limit {
			return nil, protoErr("line too long")
		}
		return trimEOL(line), nil
	}
	line = append([]byte(nil), line...)
	if !errors.Is(err, bufio.ErrBufferFull) {
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if len(line) > limit {
		return nil, protoErr("line too long")
	}
	for {
		chunk, err := r.r.ReadSlice('\n')
		line = append(line, chunk...)
		if err == nil {
			break
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			if len(line) > limit {
				return nil, protoErr("line too long")
			}
			continue
		}
		if errors.Is(err, io.EOF) && len(line) > 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if len(line) > limit {
		return nil, protoErr("line too long")
	}
	return trimEOL(line), nil
}

func trimEOL(line []byte) []byte {
	line = line[:len(line)-1]
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	return line
}

// ReadValue reads one RESP value of any type.
func (r *Reader) ReadValue() (Value, error) {
	return r.readValue(0)
}

const maxDepth = 32

func (r *Reader) readValue(depth int) (Value, error) {
	if depth > maxDepth {
		return Value{}, protoErr("nesting too deep")
	}
	line, err := r.readLine()
	if err != nil {
		return Value{}, err
	}
	if len(line) == 0 {
		return Value{}, protoErr("empty line")
	}
	t := Type(line[0])
	body := line[1:]
	switch t {
	case SimpleString, Error:
		return Value{Type: t, Str: append([]byte(nil), body...)}, nil
	case Integer:
		n, err := strconv.ParseInt(string(body), 10, 64)
		if err != nil {
			return Value{}, protoErr("invalid integer %q", body)
		}
		return Value{Type: Integer, Int: n}, nil
	case BulkString:
		n, ok := parseLen(body)
		if !ok || n < -1 || n > MaxBulkLen {
			return Value{}, protoErr("invalid bulk length %q", body)
		}
		if n == -1 {
			return Value{Type: BulkString, Null: true}, nil
		}
		buf, err := r.readBulkBody(n)
		if err != nil {
			return Value{}, err
		}
		return Value{Type: BulkString, Str: buf}, nil
	case Array:
		n, ok := parseLen(body)
		if !ok || n < -1 || n > MaxArrayLen {
			return Value{}, protoErr("invalid array length %q", body)
		}
		if n == -1 {
			return Value{Type: Array, Null: true}, nil
		}
		arr := make([]Value, n)
		for i := range arr {
			if arr[i], err = r.readValue(depth + 1); err != nil {
				return Value{}, err
			}
		}
		return Value{Type: Array, Array: arr}, nil
	}
	return Value{}, protoErr("unknown type byte %q", line[0])
}
