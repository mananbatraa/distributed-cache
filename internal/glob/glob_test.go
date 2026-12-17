package glob

import (
	"bytes"
	"testing"
)

func TestMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "", true},
		{"*", "anything", true},
		{"user:*", "user:42", true},
		{"user:*", "session:42", false},
		{"h?llo", "hello", true},
		{"h?llo", "hllo", false},
		{"h*llo", "heeeello", true},
		{"h[ae]llo", "hallo", true},
		{"h[ae]llo", "hillo", false},
		{"h[^e]llo", "hallo", true},
		{"h[^e]llo", "hello", false},
		{"h[a-c]llo", "hbllo", true},
		{"h[c-a]llo", "hbllo", true},
		{"h[a-c]llo", "hdllo", false},
		{`h\*llo`, "h*llo", true},
		{`h\*llo`, "hello", false},
		{`[\]]`, "]", true},
		{"a*b*c", "aXXbYYc", true},
		{"a*b*c", "aXXbYY", false},
		{"**x", "abcx", true},
		{"", "", true},
		{"", "a", false},
		{"abc", "ab", false},
		{"[abc", "b", true},
	}
	for _, c := range cases {
		if got := Match([]byte(c.pattern), []byte(c.s)); got != c.want {
			t.Errorf("Match(%q,%q)=%v want %v", c.pattern, c.s, got, c.want)
		}
	}
}

func TestPathologicalPatternTerminates(t *testing.T) {
	p := bytes.Repeat([]byte("*a"), 300)
	s := bytes.Repeat([]byte("a"), 4000)
	_ = Match(append(p, 'b'), s) // must return, result irrelevant
}

func FuzzMatch(f *testing.F) {
	f.Add([]byte("a*[b-d]?\\x"), []byte("aaacz x"))
	f.Fuzz(func(t *testing.T, p, s []byte) {
		if len(p) > 64 {
			return
		}
		_ = Match(p, s)
		// A pattern without metacharacters matches exactly itself.
		if !bytes.ContainsAny(p, `*?[\`) && Match(p, s) != bytes.Equal(p, s) {
			t.Fatalf("literal pattern %q vs %q", p, s)
		}
	})
}
