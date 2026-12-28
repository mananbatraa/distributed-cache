package replication

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/resp"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// testNode is a store, server and replication manager listening on a
// loopback port: the replication half of a real node.
type testNode struct {
	st   *store.Store
	srv  *server.Server
	repl *Manager
	addr string
}

func newTestNode(t testing.TB, cfg Config) *testNode {
	t.Helper()
	if cfg.PingInterval == 0 {
		cfg.PingInterval = 50 * time.Millisecond
	}
	n := &testNode{repl: New(cfg)}
	n.st = store.New(store.Config{Shards: 8, OnEffect: n.repl.Publish})
	n.srv = server.New(server.Config{Store: n.st, MaxClients: 100})
	n.repl.Attach(n.st, n.srv)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	n.addr = l.Addr().String()
	go func() { _ = n.srv.Serve(l) }()
	t.Cleanup(func() {
		n.repl.Close()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = n.srv.Close(ctx)
	})
	return n
}

func (n *testNode) set(t *testing.T, key, val string) {
	t.Helper()
	if _, err := n.st.Set(key, []byte(val), store.SetOptions{}); err != nil {
		t.Fatal(err)
	}
}

// keyspace returns key -> value|expireAt for comparing nodes.
func (n *testNode) keyspace() map[string]string {
	out := map[string]string{}
	for i := range n.st.ShardCount() {
		items, _ := n.st.SnapshotShard(i)
		for _, it := range items {
			out[it.Key] = string(it.Val) + "|" + strconv.FormatInt(it.ExpireAt, 10)
		}
	}
	return out
}

func sameKeyspace(a, b *testNode) bool {
	ka, kb := a.keyspace(), b.keyspace()
	if len(ka) != len(kb) {
		return false
	}
	for k, v := range ka {
		if kb[k] != v {
			return false
		}
	}
	return true
}

func eventually(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// proxy forwards TCP connections to target and can cut them all, which
// looks to both ends like a network failure.
type proxy struct {
	l      net.Listener
	target string
	mu     sync.Mutex
	conns  []net.Conn
	down   atomic.Bool
}

func newProxy(t *testing.T, target string) *proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{l: l, target: target}
	go p.serve()
	t.Cleanup(func() { _ = l.Close(); p.cut() })
	return p
}

func (p *proxy) addr() string { return p.l.Addr().String() }

func (p *proxy) serve() {
	for {
		c, err := p.l.Accept()
		if err != nil {
			return
		}
		if p.down.Load() {
			_ = c.Close()
			continue
		}
		u, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = c.Close()
			continue
		}
		p.mu.Lock()
		p.conns = append(p.conns, c, u)
		p.mu.Unlock()
		go func() { _, _ = io.Copy(u, c); _ = u.Close() }()
		go func() { _, _ = io.Copy(c, u); _ = c.Close() }()
	}
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

func TestFullSyncThenStreamKeepsOffsetsInStep(t *testing.T) {
	primary := newTestNode(t, Config{})
	for i := range 200 {
		primary.set(t, fmt.Sprintf("k%d", i), "v")
	}
	replica := newTestNode(t, Config{})

	// Keep writing while the replica performs its full sync, so the
	// snapshot/stream splice is exercised.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			key := fmt.Sprintf("k%d", i%300)
			if i%7 == 0 {
				primary.st.Delete(key)
			} else {
				_, _ = primary.st.Set(key, []byte(strconv.Itoa(i)), store.SetOptions{})
			}
		}
	}()
	replica.repl.Follow(primary.addr)
	eventually(t, 5*time.Second, "link up", func() bool { return replica.repl.Stats().LinkUp })
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()

	eventually(t, 5*time.Second, "keyspaces equal", func() bool { return sameKeyspace(primary, replica) })
	eventually(t, 5*time.Second, "offsets equal", func() bool {
		return replica.repl.Stats().Applied == primary.repl.Offset()
	})
	eventually(t, 5*time.Second, "ack reaches primary", func() bool {
		reps := primary.repl.Replicas()
		return len(reps) == 1 && reps[0].Synced && reps[0].AckOffset == primary.repl.Offset()
	})
	if st := primary.repl.Stats(); st.MaxLagByte != 0 || st.ServedFull != 1 {
		t.Fatalf("primary stats after catch-up: %+v", st)
	}
}

func TestPartialResyncAfterLinkDrop(t *testing.T) {
	primary := newTestNode(t, Config{})
	px := newProxy(t, primary.addr)
	replica := newTestNode(t, Config{})
	for i := range 100 {
		primary.set(t, fmt.Sprintf("k%d", i), "before")
	}
	replica.repl.Follow(px.addr())
	eventually(t, 5*time.Second, "initial sync", func() bool { return sameKeyspace(primary, replica) })

	// Cut the link and keep it down while writes happen.
	px.down.Store(true)
	px.cut()
	eventually(t, 5*time.Second, "link down", func() bool { return !replica.repl.Stats().LinkUp })
	for i := range 30 {
		primary.set(t, fmt.Sprintf("k%d", i), "during")
	}
	primary.st.Delete("k99")
	primary.set(t, "new", "key")
	px.down.Store(false)

	eventually(t, 10*time.Second, "keyspaces equal after reconnect", func() bool { return sameKeyspace(primary, replica) })
	rs, ps := replica.repl.Stats(), primary.repl.Stats()
	if rs.FullSyncs != 1 || rs.PartialSyncs < 1 {
		t.Fatalf("replica stats: %+v, want 1 full sync and a partial resync", rs)
	}
	if ps.ServedFull != 1 || ps.ServedPartial < 1 {
		t.Fatalf("primary stats: %+v", ps)
	}
	eventually(t, 5*time.Second, "offsets equal", func() bool {
		return replica.repl.Stats().Applied == primary.repl.Offset()
	})
}

func TestFullResyncWhenBacklogOverrun(t *testing.T) {
	primary := newTestNode(t, Config{BacklogSize: 512})
	px := newProxy(t, primary.addr)
	replica := newTestNode(t, Config{})
	primary.set(t, "a", "1")
	replica.repl.Follow(px.addr())
	eventually(t, 5*time.Second, "initial sync", func() bool { return replica.st.Exists("a") == 1 })

	px.down.Store(true)
	px.cut()
	eventually(t, 5*time.Second, "link down", func() bool { return !replica.repl.Stats().LinkUp })
	for i := range 100 { // far more than 512 bytes of stream
		primary.set(t, fmt.Sprintf("k%d", i), "0123456789")
	}
	px.down.Store(false)

	eventually(t, 10*time.Second, "resync", func() bool { return sameKeyspace(primary, replica) })
	if rs := replica.repl.Stats(); rs.FullSyncs != 2 {
		t.Fatalf("replica full syncs = %d, want 2 (backlog overrun)", rs.FullSyncs)
	}
}

func TestPromotionStartsNewHistory(t *testing.T) {
	// No heartbeats: every offset below is exact.
	primary := newTestNode(t, Config{PingInterval: time.Hour})
	replica := newTestNode(t, Config{PingInterval: time.Hour})
	replica.repl.Follow(primary.addr)
	eventually(t, 5*time.Second, "sync", func() bool { return replica.repl.Stats().LinkUp })
	primary.set(t, "a", "1")
	eventually(t, 5*time.Second, "stream", func() bool { return replica.repl.Offset() == primary.repl.Offset() })
	oldID := primary.repl.ReplID()
	if got := replica.repl.ReplID(); got != oldID {
		t.Fatalf("replica in sync reports ID %s, want its primary's %s", got, oldID)
	}
	at := replica.repl.Offset()

	replica.repl.BecomePrimary()
	newID := replica.repl.ReplID()
	if newID == oldID {
		t.Fatal("promotion must rotate the replication ID")
	}
	if got := replica.repl.Offset(); got != at {
		t.Fatalf("offset after promotion = %d, want it to carry on from %d", got, at)
	}
	if replica.srv.ReadOnly() {
		t.Fatal("promoted node is still read-only")
	}
	// Move past the switch: old-ID offsets up here exist in the backlog, but
	// they name different bytes than in the old primary's history.
	replica.set(t, "b", "2")
	end := replica.repl.Offset()

	cases := []struct {
		name string
		id   string
		off  int64
		want string
	}{
		{"old ID at the switch", oldID, at, "+CONTINUE "},
		{"old ID before the switch", oldID, 0, "+CONTINUE "},
		{"old ID just past the switch", oldID, at + 1, "+FULLRESYNC "},
		{"old ID at the current end", oldID, end, "+FULLRESYNC "},
		{"new ID at the current end", newID, end, "+CONTINUE "},
		{"new ID past the end", newID, end + 1, "+FULLRESYNC "},
		{"unknown ID", newReplID(), at, "+FULLRESYNC "},
		{"no ID", "?", -1, "+FULLRESYNC "},
	}
	for _, c := range cases {
		if reply := rawPsync(t, replica.addr, c.id, c.off); !bytes.HasPrefix(reply, []byte(c.want+newID)) {
			t.Errorf("%s: reply %q, want %s%s", c.name, reply, c.want, newID)
		}
	}
	info := strings.Join(replica.repl.Info(), "\n")
	for _, want := range []string{"master_replid:" + newID, "master_replid2:" + oldID, fmt.Sprintf("second_repl_offset:%d", at)} {
		if !strings.Contains(info, want) {
			t.Errorf("INFO lacks %q:\n%s", want, info)
		}
	}
}

// history returns the replication ID, the end offset and the backlog.
func (n *testNode) history() (string, int64, []byte) {
	n.repl.mu.Lock()
	defer n.repl.mu.Unlock()
	b, _ := n.repl.backlog.since(n.repl.backlog.start())
	return n.repl.replID, n.repl.backlog.end, b
}

// sameHistory reports whether both nodes are at the same point of the same
// stream, and the shorter backlog is a suffix of the longer.
func sameHistory(a, b *testNode) bool {
	ida, enda, ba := a.history()
	idb, endb, bb := b.history()
	return ida == idb && enda == endb && (bytes.HasSuffix(ba, bb) || bytes.HasSuffix(bb, ba))
}

// TestReplicasContinueFromPromotedReplica fails over twice. Each time the
// remaining replica is behind the promoted one, and must catch up from its
// backlog, never with a second full sync.
func TestReplicasContinueFromPromotedReplica(t *testing.T) {
	primary := newTestNode(t, Config{})
	r1, r2, r3 := newTestNode(t, Config{}), newTestNode(t, Config{}), newTestNode(t, Config{})
	for i := range 200 {
		primary.set(t, fmt.Sprintf("k%d", i), "initial")
	}
	for _, r := range []*testNode{r1, r2, r3} {
		r.repl.Follow(primary.addr)
	}
	eventually(t, 5*time.Second, "initial sync", func() bool {
		return sameHistory(primary, r1) && sameHistory(primary, r2) && sameHistory(primary, r3) && sameKeyspace(primary, r3)
	})

	// failOver makes next the primary while the others lag behind it.
	failOver := func(old, next *testNode, others ...*testNode) {
		t.Helper()
		for _, o := range others {
			o.repl.BecomeReplica("")
		}
		_, err := old.st.Set("ttl", []byte("crlf\r\n"), store.SetOptions{ExpireAt: time.Now().Add(time.Hour).UnixMilli()})
		if err != nil {
			t.Fatal(err)
		}
		old.st.Delete("k7")
		old.set(t, "last", old.addr)
		eventually(t, 5*time.Second, "successor catches up", func() bool { return sameHistory(old, next) && sameKeyspace(old, next) })
		old.repl.Close()
		next.repl.BecomePrimary()
		// Written before any other replica reconnects.
		next.set(t, "first", next.addr)
		for _, o := range others {
			o.repl.BecomeReplica(next.addr)
		}
		next.set(t, "second", next.addr)
		eventually(t, 5*time.Second, "others continue", func() bool {
			for _, o := range others {
				if !sameHistory(next, o) || !sameKeyspace(next, o) {
					return false
				}
			}
			return true
		})
	}
	failOver(primary, r1, r2, r3)
	failOver(r1, r2, r3)
	if st := r3.repl.Stats(); st.FullSyncs != 1 || st.PartialSyncs != 2 {
		t.Fatalf("r3 after two failovers: %+v, want 1 full and 2 partial syncs", st)
	}
	if st := r1.repl.Stats(); st.ServedFull != 0 || st.ServedPartial != 2 {
		t.Fatalf("r1 as primary: %+v, want only partial syncs served", st)
	}
}

// A replica that got further than the promoted one holds writes the new
// history never had; continuing would leave them in place for good.
func TestReplicaAheadOfPromotedOneFullSyncs(t *testing.T) {
	primary := newTestNode(t, Config{})
	behind, ahead := newTestNode(t, Config{}), newTestNode(t, Config{})
	behind.repl.Follow(primary.addr)
	ahead.repl.Follow(primary.addr)
	primary.set(t, "a", "1")
	eventually(t, 5*time.Second, "sync", func() bool { return sameHistory(primary, behind) && sameHistory(primary, ahead) })
	behind.repl.BecomeReplica("")
	primary.set(t, "lost", "write")
	eventually(t, 5*time.Second, "ahead", func() bool { return ahead.st.Exists("lost") == 1 })
	primary.repl.Close()

	behind.repl.BecomePrimary()
	for i := range 50 { // the new history grows past ahead's offset
		behind.set(t, fmt.Sprintf("n%d", i), "v")
	}
	ahead.repl.BecomeReplica(behind.addr)
	eventually(t, 5*time.Second, "resync", func() bool { return sameHistory(behind, ahead) && sameKeyspace(behind, ahead) })
	if ahead.st.Exists("lost") != 0 {
		t.Fatal("a write missing from the new history survived")
	}
	if st := ahead.repl.Stats(); st.FullSyncs != 2 {
		t.Fatalf("stats %+v, want a second full sync", st)
	}
}

func TestPromotionWithoutCompletedSyncVouchesForNothing(t *testing.T) {
	n := newTestNode(t, Config{})
	n.repl.BecomeReplica("")
	if id, off := n.repl.Position(); id != "" || off != 0 {
		t.Fatalf("position of a replica that never synced: %q %d", id, off)
	}
	// A primary that starts a full sync and dies half way through it.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	id := newReplID()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_, _ = fmt.Fprintf(c, "+FULLRESYNC %s 500\r\n*3\r\n$3\r\nSET\r\n$4\r\nhalf\r\n$1\r\nv\r\n", id)
			_, _ = c.Read(make([]byte, 256))
			_ = c.(*net.TCPConn).CloseWrite()
		}
	}()
	n.repl.BecomeReplica(l.Addr().String())
	eventually(t, 5*time.Second, "half a snapshot", func() bool { return n.st.Exists("half") == 1 })
	n.repl.BecomePrimary()
	if reply := rawPsync(t, n.addr, id, 500); !bytes.HasPrefix(reply, []byte("+FULLRESYNC "+n.repl.ReplID())) {
		t.Fatalf("PSYNC to a node with half a snapshot: %q", reply)
	}
	if info := strings.Join(n.repl.Info(), "\n"); !strings.Contains(info, "second_repl_offset:-1") {
		t.Fatalf("INFO claims a second history:\n%s", info)
	}
}

func TestDemotedPrimaryFullSyncs(t *testing.T) {
	old, next := newTestNode(t, Config{}), newTestNode(t, Config{})
	next.repl.Follow(old.addr)
	old.set(t, "a", "1")
	eventually(t, 5*time.Second, "sync", func() bool { return sameHistory(old, next) })
	next.repl.BecomePrimary()
	old.set(t, "split", "brain")
	old.repl.BecomeReplica(next.addr)
	eventually(t, 5*time.Second, "old primary resyncs", func() bool { return sameHistory(old, next) && sameKeyspace(old, next) })
	if old.st.Exists("split") != 0 || old.repl.Stats().FullSyncs != 1 {
		t.Fatalf("diverged write kept, stats %+v", old.repl.Stats())
	}
}

// TestFailoverUnderConcurrentWrites promotes a replica while clients write to
// it and its sibling reconnects: no write around the switch may be missing
// from the backlog the sibling continues from.
func TestFailoverUnderConcurrentWrites(t *testing.T) {
	primary := newTestNode(t, Config{BacklogSize: 32 << 20})
	next, sibling := newTestNode(t, Config{BacklogSize: 32 << 20}), newTestNode(t, Config{})
	next.repl.Follow(primary.addr)
	sibling.repl.Follow(primary.addr)
	primary.set(t, "a", "1")
	eventually(t, 5*time.Second, "sync", func() bool { return sameHistory(primary, next) && sameHistory(primary, sibling) })
	sibling.repl.BecomeReplica("")
	next.repl.BecomeReplica("") // same offset or further than sibling
	primary.repl.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if next.srv.ReadOnly() { // what the server checks per command
					continue
				}
				_, _ = next.st.Set(fmt.Sprintf("w%d:%d", w, i%500), []byte(strconv.Itoa(i)), store.SetOptions{})
			}
		}()
	}
	next.repl.BecomePrimary()
	sibling.repl.BecomeReplica(next.addr)
	eventually(t, 5*time.Second, "sibling continues", func() bool { return sibling.repl.Stats().LinkUp })
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
	eventually(t, 10*time.Second, "equal", func() bool { return sameHistory(next, sibling) && sameKeyspace(next, sibling) })
	if st := sibling.repl.Stats(); st.FullSyncs != 1 || st.PartialSyncs != 1 {
		t.Fatalf("sibling %+v, want to have continued", st)
	}
}

func TestQuiesceStopsHeartbeatsUntilRoleChange(t *testing.T) {
	primary, replica := newTestNode(t, Config{PingInterval: 10 * time.Millisecond}), newTestNode(t, Config{})
	replica.repl.Follow(primary.addr)
	eventually(t, 5*time.Second, "heartbeats", func() bool { return replica.repl.Stats().LinkUp && primary.repl.Offset() > 0 })
	primary.repl.Quiesce()
	primary.repl.BecomePrimary() // already primary: not a role change
	time.Sleep(20 * time.Millisecond)
	at := primary.repl.Offset()
	time.Sleep(100 * time.Millisecond)
	if got := primary.repl.Offset(); got != at {
		t.Fatalf("offset moved from %d to %d while quiesced", at, got)
	}
}

// BenchmarkResyncAfterFailover measures how long a replica takes to be in
// sync with a newly promoted primary holding 200k keys: by continuing the
// old history, and with the full sync that was needed before.
func BenchmarkResyncAfterFailover(b *testing.B) {
	keys := 200_000
	if testing.Short() { // CI only checks that it runs
		keys = 2_000
	}
	val := bytes.Repeat([]byte("v"), 100)
	for _, mode := range []string{"continue", "fullsync"} {
		b.Run(mode, func(b *testing.B) {
			primary, next, sibling := newTestNode(b, Config{}), newTestNode(b, Config{}), newTestNode(b, Config{})
			for i := range keys {
				if _, err := primary.st.Set("key:"+strconv.Itoa(i), val, store.SetOptions{}); err != nil {
					b.Fatal(err)
				}
			}
			next.repl.Follow(primary.addr)
			sibling.repl.Follow(primary.addr)
			eventually(b, 30*time.Second, "sync", func() bool { return sameHistory(primary, next) && sameHistory(primary, sibling) })
			sibling.repl.BecomeReplica("")
			next.repl.BecomeReplica("")
			primary.repl.Close()
			next.repl.BecomePrimary()
			for i := range 1000 { // written before the sibling reconnects
				if _, err := next.st.Set("key:"+strconv.Itoa(i), val, store.SetOptions{}); err != nil {
					b.Fatal(err)
				}
			}
			id, at := sibling.repl.Position()
			var sent int64
			for b.Loop() {
				b.StopTimer()
				sibling.repl.BecomeReplica("")
				eventually(b, 5*time.Second, "disconnect", func() bool { return len(next.repl.Replicas()) == 0 })
				sibling.repl.mu.Lock()
				sibling.repl.replID, sibling.repl.inHistory = id, mode == "continue"
				sibling.repl.backlog.resetTo(at)
				sibling.repl.mu.Unlock()
				b.StartTimer()
				sibling.repl.BecomeReplica(next.addr)
				for !sibling.repl.linkUp.Load() || sibling.repl.Offset() < next.repl.Offset() {
					time.Sleep(20 * time.Microsecond)
				}
				b.StopTimer()
				if reps := next.repl.Replicas(); len(reps) == 1 {
					sent += reps[0].SentBytes
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(sent)/float64(b.N), "sent-B/op")
		})
	}
}

// A replica must not follow a primary that gives its keys away.
func TestRefuseDisconnectsReplicas(t *testing.T) {
	p, r := newTestNode(t, Config{}), newTestNode(t, Config{})
	r.repl.Follow(p.addr)
	eventually(t, 5*time.Second, "in sync", func() bool { return r.repl.Stats().LinkUp })
	p.repl.Refuse()
	eventually(t, 5*time.Second, "disconnected", func() bool { return !r.repl.Stats().LinkUp && len(p.repl.Replicas()) == 0 })
	time.Sleep(300 * time.Millisecond) // the replica tries again
	if st := r.repl.Stats(); st.LinkUp || st.FullSyncs != 1 || st.PartialSyncs != 0 {
		t.Errorf("connected again: %+v", st)
	}
}

// A replica that has lost its link a few times is not slower to come back for that.
func TestBackoffStartsAgainAfterASync(t *testing.T) {
	p, r := newTestNode(t, Config{}), newTestNode(t, Config{})
	r.repl.Follow(p.addr)
	begin := time.Now()
	const drops = 6 // with doubling pauses they would take 6 s
	for i := range uint64(drops + 1) {
		eventually(t, 10*time.Second, "in sync", func() bool {
			st := r.repl.Stats()
			return st.LinkUp && st.FullSyncs+st.PartialSyncs == i+1
		})
		p.repl.mu.Lock()
		for s := range p.repl.streams {
			s.close()
		}
		p.repl.mu.Unlock()
	}
	if took := time.Since(begin); took > 3*time.Second {
		t.Errorf("%d short interruptions took %v", drops, took)
	}
}

func TestPsyncRepliesFromBacklog(t *testing.T) {
	primary := newTestNode(t, Config{})
	// Activate the backlog with a first replica handshake.
	first := rawPsync(t, primary.addr, "?", -1)
	if !bytes.HasPrefix(first, []byte("+FULLRESYNC ")) {
		t.Fatalf("first PSYNC: %q", first)
	}
	off := primary.repl.Offset()
	primary.set(t, "x", "1")
	id := primary.repl.ReplID()

	nc, err := net.Dial("tcp", primary.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_, _ = fmt.Fprintf(nc, "PSYNC %s %d\r\n", id, off)
	r := resp.NewReader(bufio.NewReader(nc))
	_ = nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	v, err := r.ReadValue()
	if err != nil || v.String() != "CONTINUE "+id {
		t.Fatalf("reply = %v, %v", v, err)
	}
	args, err := r.ReadCommand()
	if err != nil {
		t.Fatal(err)
	}
	if len(args) != 3 || string(args[0]) != "SET" || string(args[1]) != "x" || string(args[2]) != "1" {
		t.Fatalf("first streamed command = %q", args)
	}
	// An offset ahead of the primary is refused with a full resync.
	if reply := rawPsync(t, primary.addr, id, primary.repl.Offset()+1000); !bytes.HasPrefix(reply, []byte("+FULLRESYNC")) {
		t.Fatalf("PSYNC beyond the end: %q", reply)
	}
}

// rawPsync sends PSYNC on a fresh connection and returns the first reply
// line.
func rawPsync(t *testing.T, addr, id string, off int64) []byte {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_, _ = fmt.Fprintf(nc, "PSYNC %s %d\r\n", id, off)
	_ = nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, err := bufio.NewReader(nc).ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestSlowReplicaIsDisconnectedAtOutputLimit(t *testing.T) {
	primary := newTestNode(t, Config{OutputLimit: 64 << 10})
	nc, err := net.Dial("tcp", primary.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_, _ = fmt.Fprintf(nc, "PSYNC ? -1\r\n")
	eventually(t, 5*time.Second, "replica registered", func() bool { return len(primary.repl.Replicas()) == 1 })
	// Never read: socket buffers fill, then the per-replica buffer.
	val := string(bytes.Repeat([]byte("x"), 32<<10))
	deadline := time.Now().Add(10 * time.Second)
	for i := 0; len(primary.repl.Replicas()) > 0; i++ {
		if time.Now().After(deadline) {
			t.Fatal("slow replica was never disconnected")
		}
		primary.set(t, "k"+strconv.Itoa(i%64), val)
	}
}

// The sender can already be blocked in a write to the stalled replica when the
// limit is hit; the disconnect must not wait for that write to time out.
func TestOutputLimitDisconnectsWhileSenderIsBlocked(t *testing.T) {
	primary := newTestNode(t, Config{OutputLimit: 64 << 10})
	nc, err := net.Dial("tcp", primary.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_, _ = fmt.Fprintf(nc, "PSYNC ? -1\r\n")
	eventually(t, 5*time.Second, "full sync sent", func() bool {
		reps := primary.repl.Replicas()
		return len(reps) == 1 && reps[0].Synced
	})
	var s *stream
	primary.repl.mu.Lock()
	for s = range primary.repl.streams {
	}
	primary.repl.mu.Unlock()
	pending := func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.buf) > 0
	}
	// One value at a time, until the sender stops picking them up.
	val := string(bytes.Repeat([]byte("x"), 32<<10))
	blocked := false
	for i := 0; i < 10_000 && !blocked; i++ {
		primary.set(t, "k", val)
		since := time.Now()
		for pending() && !blocked {
			time.Sleep(100 * time.Microsecond)
			blocked = time.Since(since) > 500*time.Millisecond
		}
	}
	if !blocked {
		t.Fatal("the sender never blocked")
	}
	for range 4 {
		primary.set(t, "k", val)
	}
	eventually(t, 2*time.Second, "disconnect", func() bool { return len(primary.repl.Replicas()) == 0 })
}

func TestReplicaRejectsChainedPsync(t *testing.T) {
	primary := newTestNode(t, Config{})
	replica := newTestNode(t, Config{})
	replica.repl.Follow(primary.addr)
	if reply := rawPsync(t, replica.addr, "?", -1); !bytes.HasPrefix(reply, []byte("-ERR")) {
		t.Fatalf("PSYNC to a replica: %q", reply)
	}
}

func TestReplicaofDisabledInClusterMode(t *testing.T) {
	n := newTestNode(t, Config{ClusterManaged: true})
	nc, err := net.Dial("tcp", n.addr)
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	_, _ = fmt.Fprintf(nc, "REPLICAOF 127.0.0.1 1\r\n")
	_ = nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	line, _ := bufio.NewReader(nc).ReadString('\n')
	if len(line) == 0 || line[0] != '-' {
		t.Fatalf("REPLICAOF in cluster mode: %q", line)
	}
}

func TestEncodeEffectRoundTrip(t *testing.T) {
	src := store.New(store.Config{Shards: 1})
	dst := newTestNode(t, Config{})
	effects := []store.Effect{
		{Kind: store.EffectSet, Key: "plain", Val: []byte("v")},
		{Kind: store.EffectSet, Key: "ttl", Val: []byte("with\r\nCRLF"), ExpireAt: time.Now().Add(time.Hour).UnixMilli()},
		{Kind: store.EffectSet, Key: "", Val: []byte{}},
		{Kind: store.EffectSet, Key: "gone", Val: []byte("x")},
		{Kind: store.EffectDel, Key: "gone"},
	}
	var stream []byte
	for _, e := range effects {
		src.Apply(e)
		stream = encodeEffect(stream, e)
	}
	r := resp.NewReader(bufio.NewReader(bytes.NewReader(stream)))
	for {
		args, err := r.ReadCommand()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dst.repl.apply(args, true); err != nil {
			t.Fatalf("apply %q: %v", args, err)
		}
	}
	items, _ := src.SnapshotShard(0)
	got := dst.keyspace()
	if len(got) != len(items) {
		t.Fatalf("got %d keys, want %d", len(got), len(items))
	}
	for _, it := range items {
		if want := string(it.Val) + "|" + strconv.FormatInt(it.ExpireAt, 10); got[it.Key] != want {
			t.Fatalf("key %q = %q, want %q", it.Key, got[it.Key], want)
		}
	}
}

func TestApplyRejectsMalformedStream(t *testing.T) {
	n := newTestNode(t, Config{})
	cases := map[string][][]byte{
		"set arity":       {[]byte("SET"), []byte("k")},
		"set bad option":  {[]byte("SET"), []byte("k"), []byte("v"), []byte("EX"), []byte("10")},
		"set bad pxat":    {[]byte("SET"), []byte("k"), []byte("v"), []byte("PXAT"), []byte("soon")},
		"del arity":       {[]byte("DEL"), []byte("a"), []byte("b")},
		"unknown command": {[]byte("FLUSHALL")},
		"synced no arg":   {[]byte("DCACHE.SYNCED")},
		"synced negative": {[]byte("DCACHE.SYNCED"), []byte("-4")},
	}
	for name, args := range cases {
		if _, err := n.repl.apply(args, false); !errors.Is(err, errBadStream) {
			t.Errorf("%s: err = %v, want errBadStream", name, err)
		}
	}
	// A second SYNCED marker once in sync is a protocol error.
	if _, err := n.repl.apply([][]byte{[]byte("DCACHE.SYNCED"), []byte("0")}, true); !errors.Is(err, errBadStream) {
		t.Errorf("duplicate SYNCED: err = %v", err)
	}
	if off, err := n.repl.apply([][]byte{[]byte("DCACHE.SYNCED"), []byte("42")}, false); err != nil || off != 42 {
		t.Errorf("SYNCED 42 = %d, %v", off, err)
	}
	if off, err := n.repl.apply([][]byte{[]byte("PING")}, true); err != nil || off != -1 {
		t.Errorf("PING = %d, %v", off, err)
	}
}

func TestParsePsyncReply(t *testing.T) {
	cases := []struct {
		v       resp.Value
		id      string
		partial bool
		ok      bool
	}{
		{resp.Value{Type: resp.SimpleString, Str: []byte("FULLRESYNC abc 10")}, "abc", false, true},
		{resp.Value{Type: resp.SimpleString, Str: []byte("CONTINUE abc")}, "abc", true, true},
		{resp.Value{Type: resp.SimpleString, Str: []byte("CONTINUE")}, "", false, false},
		{resp.Value{Type: resp.SimpleString, Str: []byte("OK")}, "", false, false},
		{resp.Value{Type: resp.Error, Str: []byte("ERR no")}, "", false, false},
		{resp.Value{Type: resp.Integer, Int: 1}, "", false, false},
	}
	for _, c := range cases {
		id, partial, err := parsePsyncReply(c.v)
		if (err == nil) != c.ok || id != c.id || partial != c.partial {
			t.Errorf("%v: got %q %v %v", c.v, id, partial, err)
		}
	}
}

func TestTermReplaces(t *testing.T) {
	for _, c := range []struct {
		now, old Term
		want     bool
	}{
		{Term{}, Term{"p", 3}, true}, // nobody tells primaries apart
		{Term{"p", 0}, Term{}, true},
		{Term{"p", 1}, Term{"p", 1}, false}, // restarted, as its other history shows
		{Term{"p", 2}, Term{"p", 1}, true},  // promoted again
		{Term{"q", 2}, Term{"p", 1}, true},
		{Term{"q", 1}, Term{"p", 1}, true}, // both promoted; the cluster has chosen
		{Term{"q", 0}, Term{"p", 1}, false},
	} {
		if got := c.now.replaces(c.old); got != c.want {
			t.Errorf("%+v replaces %+v: %v", c.now, c.old, got)
		}
	}
}

// A primary that was restarted has nothing. Its replicas must not throw their
// data away to be like it.
func TestReplicaKeepsDataOfARestartedPrimary(t *testing.T) {
	before, after, next := newTestNode(t, Config{}), newTestNode(t, Config{}), newTestNode(t, Config{})
	r := newTestNode(t, Config{})
	if _, _, from := before.repl.Progress(); from != (Term{}) {
		t.Fatalf("a primary has its data from %+v", from)
	}
	term := Term{Primary: "p", Epoch: 4}
	r.repl.BecomeReplicaOf(before.addr, term)
	if id, _, _ := r.repl.Progress(); id != "" {
		t.Fatalf("a replica before its first sync has history %q", id)
	}
	before.set(t, "a", "1")
	eventually(t, 5*time.Second, "sync", func() bool { return sameHistory(before, r) && r.st.Exists("a") == 1 })
	if id, off, from := r.repl.Progress(); id != before.repl.ReplID() || off != r.repl.Offset() || from != term {
		t.Fatalf("progress %q %d %+v", id, off, from)
	}

	after.set(t, "b", "2")
	for _, old := range []Term{term, {Primary: "q", Epoch: 3}} {
		r.repl.BecomeReplicaOf(after.addr, old)
		time.Sleep(300 * time.Millisecond) // several attempts
		if id, _, from := r.repl.Progress(); id != before.repl.ReplID() || from != term || r.st.Exists("a") != 1 || r.st.Exists("b") != 0 {
			t.Fatalf("offered the empty store of %+v: history %q of %+v, keys %v", old, id, from, r.keyspace())
		}
	}

	next.set(t, "c", "3")
	r.repl.BecomeReplicaOf(next.addr, Term{Primary: "q", Epoch: 5})
	eventually(t, 5*time.Second, "sync with a later primary", func() bool { return sameKeyspace(next, r) })
}

func TestReplicationIDsSortByAge(t *testing.T) {
	last := ""
	for range 100 {
		id := newReplID()
		if len(id) != 40 || id <= last {
			t.Fatalf("%q after %q", id, last)
		}
		last = id
		time.Sleep(time.Microsecond)
	}
}
