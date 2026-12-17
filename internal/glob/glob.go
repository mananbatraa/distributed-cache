// Package glob implements Redis-style glob matching as used by KEYS and
// SCAN MATCH: '*' matches any run of bytes, '?' one byte, '[abc]' / '[^a-z]'
// a set, and '\' escapes the next byte. Matching is byte-wise, so it works
// on binary keys.
package glob

// Match reports whether s matches pattern.
//
// It uses the classic iterative algorithm that, on a mismatch, backtracks
// only to the most recent '*'. That is enough for glob semantics and keeps
// matching O(len(pattern)*len(s)), so patterns like "*a*a*a*a*b" cannot
// blow up exponentially.
func Match(pattern, s []byte) bool {
	p, i := 0, 0
	starP, starI := -1, 0
	for i < len(s) {
		if p < len(pattern) {
			switch pattern[p] {
			case '*':
				starP, starI = p, i
				p++
				continue
			case '?':
				p++
				i++
				continue
			case '[':
				if ok, n := matchClass(pattern[p+1:], s[i]); ok {
					p = len(pattern) - len(n)
					i++
					continue
				}
			case '\\':
				if p+1 < len(pattern) && pattern[p+1] == s[i] {
					p += 2
					i++
					continue
				}
				if p+1 == len(pattern) && s[i] == '\\' {
					p++
					i++
					continue
				}
			default:
				if pattern[p] == s[i] {
					p++
					i++
					continue
				}
			}
		}
		if starP < 0 {
			return false
		}
		starI++
		p, i = starP+1, starI
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}

// matchClass matches c against the class starting just after '[' and
// returns the rest of the pattern after the closing ']'. An unterminated
// class is treated as running to the end of the pattern, like Redis.
func matchClass(p []byte, c byte) (bool, []byte) {
	negate := false
	if len(p) > 0 && p[0] == '^' {
		negate = true
		p = p[1:]
	}
	matched := false
	for len(p) > 0 && p[0] != ']' {
		switch {
		case p[0] == '\\' && len(p) >= 2:
			if p[1] == c {
				matched = true
			}
			p = p[2:]
		case len(p) >= 3 && p[1] == '-' && p[2] != ']':
			lo, hi := p[0], p[2]
			if lo > hi {
				lo, hi = hi, lo
			}
			if c >= lo && c <= hi {
				matched = true
			}
			p = p[3:]
		default:
			if p[0] == c {
				matched = true
			}
			p = p[1:]
		}
	}
	if len(p) > 0 {
		p = p[1:] // skip ']'
	}
	return matched != negate, p
}
