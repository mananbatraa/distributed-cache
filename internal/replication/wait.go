package replication

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/server"
)

// waiter is one client blocked in WAIT.
type waiter struct {
	target int64 // offset that replicas have to acknowledge
	need   int
	done   chan error // buffered, so that waking never blocks
}

// errDemoted ends a WAIT on a primary that lost its role. Its last writes may
// not be part of the history that goes on.
var errDemoted = errors.New("the node is no longer the primary")

// Wait blocks until need replicas have confirmed every write published before the
// call, or ctx is done, and returns how many have by then. need 0 only counts.
//
// Offsets are compared, not writes: if other clients keep writing, that does not
// delay the caller, whose target is fixed.
func (m *Manager) Wait(ctx context.Context, need int) (int, error) {
	w := &waiter{need: need, done: make(chan error, 1)}
	m.nWaiters.Add(1) // before counting: see wakeWaiters
	defer m.nWaiters.Add(-1)

	m.mu.Lock()
	if m.isReplica.Load() {
		m.mu.Unlock()
		return 0, errDemoted
	}
	// A replica acknowledges 0 while it is still loading the snapshot. No
	// target is 0, so that this never counts.
	w.target = max(m.writeEnd, 1)
	if n := m.ackedLocked(w.target); n >= need {
		m.mu.Unlock()
		return n, nil
	}
	// Replicas answer a PING at once, instead of with their next periodic ACK.
	// One after the last write serves all clients that wait for it.
	if len(m.streams) > 0 && m.pingEnd < w.target && !m.quiet.Load() {
		m.pingLocked()
	}
	m.waiters[w] = struct{}{}
	m.mu.Unlock()

	var err error
	select {
	case err = <-w.done:
	case <-ctx.Done():
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.waiters, w)
	if err == nil && m.isReplica.Load() {
		err = errDemoted
	}
	if err != nil {
		return 0, err
	}
	return m.ackedLocked(w.target), nil
}

// ackedLocked counts the connected replicas that have everything up to target.
func (m *Manager) ackedLocked(target int64) int {
	n := 0
	for s := range m.streams {
		if s.acked.Load() >= target {
			n++
		}
	}
	return n
}

// wakeWaiters runs after an acknowledgement has been stored. A client either
// counted that one already or had raised nWaiters before, and is found here.
func (m *Manager) wakeWaiters() {
	if m.nWaiters.Load() == 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for w := range m.waiters {
		if m.ackedLocked(w.target) >= w.need {
			w.done <- nil
			delete(m.waiters, w)
		}
	}
}

func (m *Manager) failWaitersLocked() {
	for w := range m.waiters {
		w.done <- errDemoted
		delete(m.waiters, w)
	}
}

const (
	errWaitOnReplica = "ERR WAIT cannot be used with replica instances"
	errWaitDemoted   = "UNBLOCKED the node was demoted, writes since the last WAIT may be lost"
)

// cmdWait is WAIT numreplicas timeout, as in Redis: the timeout is in
// milliseconds, 0 means none, and the reply is the number of replicas that have
// the client's writes, also if that is less than it asked for.
func (m *Manager) cmdWait(c *server.Conn, args [][]byte) {
	need, err := strconv.ParseInt(string(args[1]), 10, 32)
	if err != nil {
		c.W().Error("ERR value is not an integer or out of range")
		return
	}
	if need < 0 {
		c.W().Error("ERR value is out of range, must be positive")
		return
	}
	ms, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil || ms > math.MaxInt64/int64(time.Millisecond) {
		c.W().Error("ERR timeout is not an integer or out of range")
		return
	}
	if ms < 0 {
		c.W().Error("ERR timeout is negative")
		return
	}
	if m.isReplica.Load() && !c.LostWrites() {
		c.W().Error(errWaitOnReplica)
		return
	}
	var n int
	if need == 0 {
		n, err = m.Wait(context.Background(), 0)
	} else {
		ctx, stop := c.Block()
		if ms > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
			defer cancel()
		}
		n, err = m.Wait(ctx, int(need))
		stop()
	}
	// The node may also have been demoted and promoted again since the write.
	if err != nil || c.LostWrites() {
		c.ForgetWrites()
		c.W().Error(errWaitDemoted)
		return
	}
	if need > 0 && n >= int(need) {
		c.ForgetWrites()
	}
	c.W().Int(int64(n))
}
