package replication

// backlog is a fixed-size ring holding the most recent bytes of the
// replication stream, addressed by absolute stream offset. A replica that
// reconnects with an offset still inside the ring can continue from there
// (partial resync) instead of transferring the whole keyspace again.
//
// Offsets count every byte ever written for the current replication ID,
// including bytes that have already fallen out of the ring.
type backlog struct {
	buf []byte // ring storage; len(buf) is the capacity, 0 disables history
	end int64  // offset one past the last byte written (master_repl_offset)
	n   int    // bytes currently held, <= len(buf)
}

func newBacklog(size int) *backlog { return &backlog{buf: make([]byte, size)} }

// start is the offset of the oldest byte still held.
func (b *backlog) start() int64 { return b.end - int64(b.n) }

// write appends p, overwriting the oldest bytes once the ring is full.
func (b *backlog) write(p []byte) {
	b.end += int64(len(p))
	size := len(b.buf)
	if size == 0 {
		return
	}
	if len(p) >= size {
		copy(b.buf, p[len(p)-size:])
		b.n = size
		// Keep the invariant that position end%size is the next write slot.
		rotate(b.buf, int(b.end%int64(size)))
		return
	}
	pos := int((b.end - int64(len(p))) % int64(size))
	k := copy(b.buf[pos:], p)
	copy(b.buf, p[k:])
	b.n = min(b.n+len(p), size)
}

// rotate shifts buf right by k so that its first byte ends up at index k.
func rotate(buf []byte, k int) {
	if k == 0 {
		return
	}
	tmp := make([]byte, len(buf))
	for i, c := range buf {
		tmp[(i+k)%len(buf)] = c
	}
	copy(buf, tmp)
}

// since returns a copy of the bytes from off to the end of the stream, or
// false when off is outside the history the ring still holds.
func (b *backlog) since(off int64) ([]byte, bool) {
	if off < b.start() || off > b.end {
		return nil, false
	}
	n := int(b.end - off)
	out := make([]byte, n)
	if n == 0 {
		return out, true
	}
	size := int64(len(b.buf))
	pos := int(off % size)
	k := copy(out, b.buf[pos:])
	copy(out[k:], b.buf)
	return out, true
}

// resetTo forgets all history and continues counting at off, where a full
// sync joins the stream (0 for a history of our own).
func (b *backlog) resetTo(off int64) { b.end, b.n = off, 0 }
