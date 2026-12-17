package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func readCmd(t *testing.T, in string) [][]byte {
	t.Helper()
	args, err := NewReader(strings.NewReader(in)).ReadCommand()
	if err != nil {
		t.Fatalf("ReadCommand(%q): %v", in, err)
	}
	return args
}

func asStrings(args [][]byte) []string {
	out := make([]string, len(args))
	for i, a := range args {
		out[i] = string(a)
	}
	return out
}

func TestReadCommandArray(t *testing.T) {
	got := asStrings(readCmd(t, "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nva\r\nl\r\n"))
	want := []string{"SET", "key", "va\r\nl"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %q want %q", got, want)
	}
}

func TestReadCommandEmptyBulk(t *testing.T) {
	got := readCmd(t, "*2\r\n$3\r\nGET\r\n$0\r\n\r\n")
	if len(got) != 2 || len(got[1]) != 0 {
		t.Fatalf("got %q", got)
	}
}

func TestReadCommandInline(t *testing.T) {
	cases := map[string][]string{
		"PING\r\n":                     {"PING"},
		"set  k   v\n":                 {"set", "k", "v"},
		`SET k "hello world"` + "\r\n": {"SET", "k", "hello world"},
		`SET k 'single q'` + "\r\n":    {"SET", "k", "single q"},
		`SET k "a\nb\"c"` + "\r\n":     {"SET", "k", "a\nb\"c"},
		`SET k ""` + "\r\n":            {"SET", "k", ""},
		"\r\n":                         nil,
		"  \t \r\n":                    nil,
	}
	for in, want := range cases {
		got := asStrings(readCmd(t, in))
		if strings.Join(got, "|") != strings.Join(want, "|") || len(got) != len(want) {
			t.Errorf("%q: got %q want %q", in, got, want)
		}
	}
}

func TestReadCommandInlineUnbalancedQuotes(t *testing.T) {
	_, err := NewReader(strings.NewReader("SET k \"oops\r\n")).ReadCommand()
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("want protocol error, got %v", err)
	}
}

func TestReadCommandPipelined(t *testing.T) {
	r := NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\nPING\r\n"))
	var all []string
	for {
		args, err := r.ReadCommand()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, strings.Join(asStrings(args), " "))
	}
	if strings.Join(all, ",") != "PING,ECHO hi,PING" {
		t.Fatalf("got %q", all)
	}
}

func TestReadCommandErrors(t *testing.T) {
	cases := []string{
		"*2\r\n$3\r\nGET\r\n:1\r\n", // non-bulk element
		"*1\r\n$3\r\nGETX\r\n",      // missing CRLF after bulk
		"*1\r\n$-5\r\n",             // bad bulk length
		"*99999999999\r\n",          // array too large
		"*1\r\n$abc\r\n",            // bad bulk length
		"*1\r\n?3\r\n",              // unknown type
	}
	for _, in := range cases {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		if !errors.Is(err, ErrProtocol) {
			t.Errorf("%q: want protocol error, got %v", in, err)
		}
	}
}

func TestReadCommandTruncated(t *testing.T) {
	for _, in := range []string{"*2\r\n$3\r\nGET\r\n", "*1\r\n$10\r\nabc", "PING"} {
		_, err := NewReader(strings.NewReader(in)).ReadCommand()
		if !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
			t.Errorf("%q: want EOF-ish error, got %v", in, err)
		}
	}
}

func TestInlineLineTooLong(t *testing.T) {
	in := strings.Repeat("a", MaxInlineLen+10) + "\r\n"
	_, err := NewReader(bufio.NewReaderSize(strings.NewReader(in), 16)).ReadCommand()
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("want protocol error, got %v", err)
	}
}

func TestWriterRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.OK()
	w.Error("ERR boom")
	w.Int(-42)
	w.Bulk([]byte("hello"))
	w.BulkString("")
	w.Null()
	w.NullArray()
	w.ArrayHeader(2)
	w.Int(1)
	w.BulkString("x")
	w.Command([]byte("SET"), []byte("k"), []byte("v"))
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	want := "+OK\r\n-ERR boom\r\n:-42\r\n$5\r\nhello\r\n$0\r\n\r\n$-1\r\n*-1\r\n*2\r\n:1\r\n$1\r\nx\r\n*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"
	if buf.String() != want {
		t.Fatalf("got %q\nwant %q", buf.String(), want)
	}

	r := NewReader(&buf)
	var got []string
	for {
		v, err := r.ReadValue()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, v.String())
	}
	exp := "OK,ERR(ERR boom),-42,hello,,(nil),(nil array),[1 x],[SET k v]"
	if strings.Join(got, ",") != exp {
		t.Fatalf("decoded %q", strings.Join(got, ","))
	}
}

func TestWriterValueEcho(t *testing.T) {
	in := "*4\r\n+OK\r\n:7\r\n$-1\r\n*1\r\n$2\r\nhi\r\n"
	v, err := NewReader(strings.NewReader(in)).ReadValue()
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := NewWriter(&buf)
	w.Value(v)
	_ = w.Flush()
	if buf.String() != in {
		t.Fatalf("got %q want %q", buf.String(), in)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestWriterStickyError(t *testing.T) {
	w := NewWriter(failWriter{})
	w.Bulk(bytes.Repeat([]byte("x"), 64*1024)) // larger than the buffer: forces a write
	w.OK()
	if w.Err() == nil || w.Flush() == nil {
		t.Fatal("expected sticky error")
	}
}

func FuzzReadCommand(f *testing.F) {
	for _, s := range []string{
		"*1\r\n$4\r\nPING\r\n", "PING\r\n", `SET a "b c"` + "\r\n",
		"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", "*-1\r\n", "*1\r\n*1\r\n$1\r\na\r\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		r := NewReader(bytes.NewReader(data))
		for range 16 {
			args, err := r.ReadCommand()
			if err != nil {
				return
			}
			// Whatever parsed must re-encode and parse back identically.
			var buf bytes.Buffer
			w := NewWriter(&buf)
			w.Command(args...)
			_ = w.Flush()
			back, err := NewReader(&buf).ReadCommand()
			if err != nil {
				t.Fatalf("re-parse failed: %v", err)
			}
			if len(back) != len(args) {
				t.Fatalf("arg count changed: %d vs %d", len(back), len(args))
			}
			for i := range args {
				if !bytes.Equal(back[i], args[i]) {
					t.Fatalf("arg %d changed", i)
				}
			}
		}
	})
}

// loopReader replays the same bytes forever.
type loopReader struct {
	data []byte
	off  int
}

func (l *loopReader) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		c := copy(p[n:], l.data[l.off:])
		n += c
		l.off = (l.off + c) % len(l.data)
	}
	return n, nil
}

func BenchmarkReadCommand(b *testing.B) {
	cmd := []byte("*3\r\n$3\r\nSET\r\n$16\r\nkey:000000012345\r\n$64\r\n" + strings.Repeat("v", 64) + "\r\n")
	r := NewReader(&loopReader{data: cmd})
	b.ReportAllocs()
	b.SetBytes(int64(len(cmd)))
	for b.Loop() {
		if _, err := r.ReadCommand(); err != nil {
			b.Fatal(err)
		}
	}
}

// FuzzCommandArrayMatchesReadValue checks the allocation-light command
// decoder against the general value decoder on the same input.
func FuzzCommandArrayMatchesReadValue(f *testing.F) {
	for _, s := range []string{
		"*1\r\n$4\r\nPING\r\n", "*2\r\n$3\r\nGET\r\n$1\r\nk\r\n", "*-1\r\n", "*0\r\n",
		"*1\r\n:1\r\n", "*1\r\n$-1\r\n", "*2\r\n$1\r\na\r\n$2\r\nb\r\n", "*1\r\n$01\r\nx\r\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || data[0] != '*' {
			return
		}
		args, errFast := NewReader(bytes.NewReader(data)).ReadCommand()
		v, errSlow := NewReader(bytes.NewReader(data)).ReadValue()
		if errSlow == nil && !v.Null {
			for _, a := range v.Array {
				if a.Type != BulkString || a.Null {
					errSlow = protoErr("expected bulk string in command array")
					break
				}
			}
		}
		if (errFast == nil) != (errSlow == nil) {
			t.Fatalf("fast err %v, slow err %v", errFast, errSlow)
		}
		if errFast != nil {
			return
		}
		if len(args) != len(v.Array) {
			t.Fatalf("fast %d args, slow %d", len(args), len(v.Array))
		}
		for i := range args {
			if !bytes.Equal(args[i], v.Array[i].Str) {
				t.Fatalf("arg %d: %q vs %q", i, args[i], v.Array[i].Str)
			}
		}
	})
}
