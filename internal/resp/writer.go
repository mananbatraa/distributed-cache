package resp

import (
	"bufio"
	"io"
	"strconv"
)

// Writer encodes RESP replies into a buffered stream. Errors are sticky:
// after the first failed write every call is a no-op and Flush returns the
// error, so handlers do not need to check each write.
type Writer struct {
	w       *bufio.Writer
	err     error
	scratch []byte
}

// NewWriter wraps w with a 32 KiB buffer.
func NewWriter(w io.Writer) *Writer {
	return &Writer{w: bufio.NewWriterSize(w, 32*1024)}
}

func (w *Writer) write(p []byte) {
	if w.err != nil {
		return
	}
	_, w.err = w.w.Write(p)
}

func (w *Writer) header(t Type, n int64) {
	w.scratch = append(w.scratch[:0], byte(t))
	w.scratch = strconv.AppendInt(w.scratch, n, 10)
	w.scratch = append(w.scratch, '\r', '\n')
	w.write(w.scratch)
}

// SimpleString writes "+s\r\n". s must not contain CR or LF.
func (w *Writer) SimpleString(s string) {
	w.scratch = append(append(append(w.scratch[:0], '+'), s...), '\r', '\n')
	w.write(w.scratch)
}

// OK writes "+OK".
func (w *Writer) OK() { w.SimpleString("OK") }

// Error writes "-msg\r\n". By convention msg starts with an error code such
// as ERR, WRONGTYPE or MOVED.
func (w *Writer) Error(msg string) {
	w.scratch = append(append(append(w.scratch[:0], '-'), msg...), '\r', '\n')
	w.write(w.scratch)
}

// Int writes an integer reply.
func (w *Writer) Int(n int64) { w.header(Integer, n) }

// Bulk writes a bulk string.
func (w *Writer) Bulk(b []byte) {
	w.header(BulkString, int64(len(b)))
	w.write(b)
	w.write(crlf)
}

// BulkString writes s as a bulk string.
func (w *Writer) BulkString(s string) {
	w.header(BulkString, int64(len(s)))
	if w.err == nil {
		_, w.err = w.w.WriteString(s)
	}
	w.write(crlf)
}

// Null writes the RESP2 null bulk string.
func (w *Writer) Null() { w.write(nullBulk) }

// NullArray writes the RESP2 null array.
func (w *Writer) NullArray() { w.write(nullArray) }

// ArrayHeader starts an array of n elements; the caller writes them next.
func (w *Writer) ArrayHeader(n int) { w.header(Array, int64(n)) }

// Command writes args as an array of bulk strings, i.e. a request.
func (w *Writer) Command(args ...[]byte) {
	w.ArrayHeader(len(args))
	for _, a := range args {
		w.Bulk(a)
	}
}

// Value writes any decoded value back out.
func (w *Writer) Value(v Value) {
	switch v.Type {
	case SimpleString:
		w.SimpleString(string(v.Str))
	case Error:
		w.Error(string(v.Str))
	case Integer:
		w.Int(v.Int)
	case BulkString:
		if v.Null {
			w.Null()
			return
		}
		w.Bulk(v.Str)
	case Array:
		if v.Null {
			w.NullArray()
			return
		}
		w.ArrayHeader(len(v.Array))
		for _, e := range v.Array {
			w.Value(e)
		}
	}
}

// Flush sends buffered output and returns the first error seen.
func (w *Writer) Flush() error {
	if w.err != nil {
		return w.err
	}
	w.err = w.w.Flush()
	return w.err
}

// Err returns the sticky error, if any.
func (w *Writer) Err() error { return w.err }

// Buffered reports bytes waiting to be flushed.
func (w *Writer) Buffered() int { return w.w.Buffered() }

var (
	crlf      = []byte("\r\n")
	nullBulk  = []byte("$-1\r\n")
	nullArray = []byte("*-1\r\n")
)

// Raw writes p unchanged; p must already be valid RESP.
func (w *Writer) Raw(p []byte) { w.write(p) }
