package replication

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

type rawClient struct {
	t  *testing.T
	nc net.Conn
	r  *bufio.Reader
}

func dial(t *testing.T, n *testNode) *rawClient {
	t.Helper()
	nc, err := net.Dial("tcp", n.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	_ = nc.SetDeadline(time.Now().Add(20 * time.Second))
	return &rawClient{t: t, nc: nc, r: bufio.NewReader(nc)}
}

func (c *rawClient) send(lines ...string) {
	c.t.Helper()
	if _, err := c.nc.Write([]byte(strings.Join(lines, "\r\n") + "\r\n")); err != nil {
		c.t.Fatal(err)
	}
}

func (c *rawClient) expect(prefix string) {
	c.t.Helper()
	l, err := c.r.ReadString('\n')
	if err != nil {
		c.t.Fatalf("waiting for %q: %v", prefix, err)
	}
	l = strings.TrimSpace(l)
	// Of an error only the beginning has to match.
	if l != prefix && (prefix[0] != '-' || !strings.HasPrefix(l, prefix)) {
		c.t.Fatalf("reply %q, want %q", l, prefix)
	}
}

func waiting(n *testNode) int {
	n.repl.mu.Lock()
	defer n.repl.mu.Unlock()
	return len(n.repl.waiters)
}

func follow(t *testing.T, primary *testNode, rs ...*testNode) {
	t.Helper()
	for _, r := range rs {
		r.repl.Follow(primary.addr)
	}
	eventually(t, 5*time.Second, "replicas in sync", func() bool {
		for _, r := range rs {
			if !r.repl.Stats().LinkUp {
				return false
			}
		}
		return true
	})
}

// With an hour between heartbeats, only the PING that WAIT sends itself can make
// the replicas answer.
func TestWaitDoesNotDependOnTheHeartbeat(t *testing.T) {
	cfg := Config{PingInterval: time.Hour}
	primary, r1, r2 := newTestNode(t, cfg), newTestNode(t, cfg), newTestNode(t, cfg)
	follow(t, primary, r1, r2)
	c := dial(t, primary)
	for i := range 20 {
		c.send(fmt.Sprintf("SET k%d v", i), "WAIT 2 10000")
		c.expect("+OK")
		c.expect(":2")
		if r1.st.Len() != i+1 || r2.st.Len() != i+1 {
			t.Fatalf("confirmed %d writes, replicas have %d and %d", i+1, r1.st.Len(), r2.st.Len())
		}
	}
	// Nothing new to wait for: no traffic either.
	before := primary.repl.Offset()
	c.send("WAIT 2 10000", "WAIT 0 0")
	c.expect(":2")
	c.expect(":2")
	if off := primary.repl.Offset(); off != before {
		t.Fatalf("WAIT without writes moved the offset from %d to %d", before, off)
	}
}

func TestWaitTimesOutWithTheNumberReached(t *testing.T) {
	primary, r1 := newTestNode(t, Config{}), newTestNode(t, Config{})
	c := dial(t, primary)
	c.send("SET a 1", "WAIT 1 50")
	c.expect("+OK")
	c.expect(":0") // no replica at all
	follow(t, primary, r1)
	start := time.Now()
	c.send("SET a 2", "WAIT 3 300", "GET a")
	c.expect("+OK")
	c.expect(":1")
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("returned after %v, before the timeout", d)
	}
	c.expect("$1") // the command behind it was kept
	c.expect("2")
	if n := waiting(primary); n != 0 {
		t.Fatalf("%d waiters left behind", n)
	}
}

// The write is older than the first replica, so it has no offset. Only a
// replica that has loaded the whole snapshot counts.
func TestWaitCoversWritesFromBeforeTheFirstReplica(t *testing.T) {
	primary, r1 := newTestNode(t, Config{}), newTestNode(t, Config{})
	for i := range 5000 {
		primary.set(t, fmt.Sprint("k", i), strings.Repeat("x", 200))
	}
	c := dial(t, primary)
	c.send("SET last 1", "WAIT 1 0")
	c.expect("+OK") // sent before the client is blocked
	eventually(t, 5*time.Second, "client blocked", func() bool { return waiting(primary) == 1 })
	r1.repl.Follow(primary.addr)
	c.expect(":1")
	if n := r1.st.Len(); n != 5001 {
		t.Fatalf("confirmed while the replica has %d of 5001 keys", n)
	}
}

// A replica that is still loading acknowledges 0. That must not count, not even
// on a primary whose stream is empty.
func TestWaitIgnoresAReplicaThatIsLoading(t *testing.T) {
	primary := newTestNode(t, Config{PingInterval: time.Hour})
	primary.set(t, "a", "1")
	loading := dial(t, primary)
	loading.send("PSYNC ? -1", "REPLCONF ACK 0")
	eventually(t, 5*time.Second, "PSYNC", func() bool { return primary.repl.Stats().Replicas == 1 })
	c := dial(t, primary)
	c.send("WAIT 0 0", "WAIT 1 100")
	c.expect(":0")
	c.expect(":0")
}

func TestWaitWithManyWriters(t *testing.T) {
	primary, r1, r2 := newTestNode(t, Config{}), newTestNode(t, Config{}), newTestNode(t, Config{})
	follow(t, primary, r1, r2)
	var wg sync.WaitGroup
	for w := range 16 {
		c := dial(t, primary)
		wg.Go(func() {
			for i := range 100 {
				k := fmt.Sprintf("k%d-%d", w, i)
				_, err := c.nc.Write([]byte("SET " + k + " v\r\nWAIT 2 10000\r\n"))
				ok, err1 := c.r.ReadString('\n')
				n, err2 := c.r.ReadString('\n')
				if err != nil || err1 != nil || err2 != nil || ok != "+OK\r\n" || n != ":2\r\n" {
					t.Errorf("%s: %q %q %v %v %v", k, ok, n, err, err1, err2)
					return
				}
				for _, r := range []*testNode{r1, r2} {
					if _, found := r.st.Get(k); !found {
						t.Errorf("%s confirmed but missing on a replica", k)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}

func TestWaitEndsWhenThePrimaryIsDemoted(t *testing.T) {
	primary, other := newTestNode(t, Config{}), newTestNode(t, Config{})
	c := dial(t, primary)
	c.send("SET a 1", "WAIT 1 0")
	c.expect("+OK")
	eventually(t, 5*time.Second, "client blocked", func() bool { return waiting(primary) == 1 })
	primary.repl.Follow(other.addr)
	c.expect("-UNBLOCKED")
	c.send("WAIT 0 0")
	c.expect("-ERR WAIT cannot be used with replica instances")
}

// The write is lost with the demotion. That the node is a primary again by the
// time of the WAIT must not hide it.
func TestWaitReportsWritesLostInAnEarlierDemotion(t *testing.T) {
	primary, other := newTestNode(t, Config{}), newTestNode(t, Config{})
	c := dial(t, primary)
	c.send("SET a 1")
	c.expect("+OK")
	follow(t, other, primary)
	primary.repl.BecomePrimary()
	r1 := newTestNode(t, Config{})
	follow(t, primary, r1)
	c.send("WAIT 1 1000")
	c.expect("-UNBLOCKED")
	c.send("SET a 2", "WAIT 1 5000")
	c.expect("+OK")
	c.expect(":1")
}

func TestWaitEndsWithTheClientOrTheServer(t *testing.T) {
	n := newTestNode(t, Config{})
	gone, other := dial(t, n), dial(t, n)
	gone.send("SET a 1", "WAIT 1 0", "PING")
	gone.expect("+OK")
	other.send("SET a 1", "WAIT 1 0")
	other.expect("+OK")
	eventually(t, 5*time.Second, "clients blocked", func() bool { return waiting(n) == 2 })
	_ = gone.nc.Close()
	eventually(t, 5*time.Second, "disconnect noticed", func() bool { return waiting(n) == 1 && n.srv.ClientCount() == 1 })

	// More than the read buffer holds, so the connection is no longer watched.
	go func() { _, _ = other.nc.Write([]byte(strings.Repeat("PING\r\n", 20000))) }()
	time.Sleep(50 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := n.srv.Close(ctx); err != nil {
		t.Fatalf("server did not close: %v", err)
	}
}

func TestWaitArguments(t *testing.T) {
	c := dial(t, newTestNode(t, Config{}))
	for args, want := range map[string]string{
		"1":                     "-ERR wrong number of arguments",
		"x 0":                   "-ERR value is not an integer",
		"-1 0":                  "-ERR value is out of range",
		"1 x":                   "-ERR timeout is not an integer",
		"1 -1":                  "-ERR timeout is negative",
		"1 9223372036854775807": "-ERR timeout is not an integer",
		"0 0":                   ":0",
	} {
		c.send("WAIT " + args)
		c.expect(want)
	}
}

func BenchmarkWait(b *testing.B) {
	primary, r1 := newTestNode(b, Config{PingInterval: time.Second}), newTestNode(b, Config{PingInterval: time.Second})
	r1.repl.Follow(primary.addr)
	eventually(b, 5*time.Second, "in sync", func() bool { return r1.repl.Stats().LinkUp })
	nc, err := net.Dial("tcp", primary.addr)
	if err != nil {
		b.Fatal(err)
	}
	defer nc.Close()
	r := bufio.NewReader(nc)
	for b.Loop() {
		if _, err := nc.Write([]byte("SET k v\r\nWAIT 1 1000\r\n")); err != nil {
			b.Fatal(err)
		}
		for range 2 {
			if _, err := r.ReadString('\n'); err != nil {
				b.Fatal(err)
			}
		}
	}
}
