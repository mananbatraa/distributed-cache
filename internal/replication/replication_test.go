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

func newTestNode(t *testing.T, cfg Config) *testNode {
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

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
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
	primary := newTestNode(t, Config{})
	replica := newTestNode(t, Config{})
	primary.set(t, "a", "1")
	replica.repl.Follow(primary.addr)
	eventually(t, 5*time.Second, "sync", func() bool { return replica.repl.Stats().LinkUp })
	oldID := replica.repl.ReplID()

	replica.repl.BecomePrimary()
	if replica.repl.ReplID() == oldID {
		t.Fatal("promotion must rotate the replication ID")
	}
	if replica.repl.Offset() != 0 {
		t.Fatalf("offset after promotion = %d, want 0", replica.repl.Offset())
	}
	if replica.srv.ReadOnly() {
		t.Fatal("promoted node is still read-only")
	}
	// A replica asking the promoted node to continue the old history gets
	// a full resync.
	reply := rawPsync(t, replica.addr, primary.repl.ReplID(), primary.repl.Offset())
	if !bytes.HasPrefix(reply, []byte("+FULLRESYNC "+replica.repl.ReplID())) {
		t.Fatalf("PSYNC with a foreign ID: %q", reply)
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
