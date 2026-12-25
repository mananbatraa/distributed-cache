package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mananbatraa/distributed-cache/internal/store"
)

type testServer struct {
	srv  *Server
	addr string
}

func startServer(t *testing.T, cfg Config) *testServer {
	t.Helper()
	if cfg.Store == nil {
		cfg.Store = store.New(store.Config{})
	}
	srv := New(cfg)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Close(ctx)
	})
	return &testServer{srv: srv, addr: l.Addr().String()}
}

func newClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// raw sends one request line by line and returns the raw reply text.
type rawConn struct {
	t  *testing.T
	nc net.Conn
	br *bufio.Reader
}

func dialRaw(t *testing.T, addr string) *rawConn {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nc.Close() })
	_ = nc.SetDeadline(time.Now().Add(5 * time.Second))
	return &rawConn{t: t, nc: nc, br: bufio.NewReader(nc)}
}

func (r *rawConn) send(s string) {
	r.t.Helper()
	if _, err := r.nc.Write([]byte(s)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rawConn) line() string {
	r.t.Helper()
	l, err := r.br.ReadString('\n')
	if err != nil {
		r.t.Fatalf("read: %v", err)
	}
	return strings.TrimRight(l, "\r\n")
}

func TestGoRedisBasicCommands(t *testing.T) {
	ts := startServer(t, Config{})
	ctx := context.Background()
	c := newClient(t, ts.addr)

	if v, err := c.Ping(ctx).Result(); err != nil || v != "PONG" {
		t.Fatalf("ping: %v %v", v, err)
	}
	if err := c.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if v, _ := c.Get(ctx, "k").Result(); v != "v" {
		t.Fatalf("get %q", v)
	}
	if _, err := c.Get(ctx, "missing").Result(); !errors.Is(err, redis.Nil) {
		t.Fatalf("want redis.Nil, got %v", err)
	}
	if n, _ := c.Incr(ctx, "n").Result(); n != 1 {
		t.Fatal("incr")
	}
	if n, _ := c.IncrBy(ctx, "n", 41).Result(); n != 42 {
		t.Fatal("incrby")
	}
	if n, _ := c.DecrBy(ctx, "n", 2).Result(); n != 40 {
		t.Fatal("decrby")
	}
	if n, _ := c.Decr(ctx, "n").Result(); n != 39 {
		t.Fatal("decr")
	}
	if err := c.Incr(ctx, "k").Err(); err == nil || !strings.Contains(err.Error(), "not an integer") {
		t.Fatalf("incr on non-int: %v", err)
	}
	if ok, _ := c.SetNX(ctx, "k", "x", 0).Result(); ok {
		t.Fatal("setnx on existing")
	}
	if n, _ := c.Append(ctx, "k", "123").Result(); n != 4 {
		t.Fatal("append")
	}
	if n, _ := c.StrLen(ctx, "k").Result(); n != 4 {
		t.Fatal("strlen")
	}
	if err := c.MSet(ctx, "a", "1", "b", "2").Err(); err != nil {
		t.Fatal(err)
	}
	vals, _ := c.MGet(ctx, "a", "nope", "b").Result()
	if fmt.Sprint(vals) != "[1 <nil> 2]" {
		t.Fatalf("mget %v", vals)
	}
	if n, _ := c.Exists(ctx, "a", "b", "nope").Result(); n != 2 {
		t.Fatal("exists")
	}
	if n, _ := c.Del(ctx, "a", "nope").Result(); n != 1 {
		t.Fatal("del")
	}
	if v, _ := c.Do(ctx, "GETSET", "b", "3").Text(); v != "2" {
		t.Fatal("getset")
	}
	if v, _ := c.GetDel(ctx, "b").Result(); v != "3" {
		t.Fatal("getdel")
	}
	if n, _ := c.DBSize(ctx).Result(); n != 2 { // k, n
		t.Fatalf("dbsize %d", n)
	}
	if typ, _ := c.Type(ctx, "k").Result(); typ != "string" {
		t.Fatal("type")
	}
	if typ, _ := c.Type(ctx, "zz").Result(); typ != "none" {
		t.Fatal("type none")
	}
	if err := c.FlushAll(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if n, _ := c.DBSize(ctx).Result(); n != 0 {
		t.Fatal("flushall")
	}
}

func TestGoRedisTTLCommands(t *testing.T) {
	ts := startServer(t, Config{})
	ctx := context.Background()
	c := newClient(t, ts.addr)

	c.Set(ctx, "k", "v", 10*time.Second)
	if d, _ := c.TTL(ctx, "k").Result(); d != 10*time.Second {
		t.Fatalf("ttl %v", d)
	}
	if d, _ := c.PTTL(ctx, "k").Result(); d <= 9*time.Second || d > 10*time.Second {
		t.Fatalf("pttl %v", d)
	}
	if ok, _ := c.Persist(ctx, "k").Result(); !ok {
		t.Fatal("persist")
	}
	if d, _ := c.TTL(ctx, "k").Result(); d != -1 {
		t.Fatalf("ttl after persist %v", d)
	}
	if d, _ := c.TTL(ctx, "missing").Result(); d != -2 {
		t.Fatalf("ttl missing %v", d)
	}
	if ok, _ := c.Expire(ctx, "k", time.Minute).Result(); !ok {
		t.Fatal("expire")
	}
	if ok, _ := c.ExpireNX(ctx, "k", time.Hour).Result(); ok {
		t.Fatal("expire NX with TTL")
	}
	if ok, _ := c.ExpireGT(ctx, "k", time.Hour).Result(); !ok {
		t.Fatal("expire GT")
	}
	at := time.Now().Add(2 * time.Hour).Truncate(time.Second)
	if ok, _ := c.ExpireAt(ctx, "k", at).Result(); !ok {
		t.Fatal("expireat")
	}
	if ts, _ := c.ExpireTime(ctx, "k").Result(); ts != time.Duration(at.Unix())*time.Second {
		t.Fatalf("expiretime %v", ts)
	}
	c.Set(ctx, "short", "v", 50*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if _, err := c.Get(ctx, "short").Result(); !errors.Is(err, redis.Nil) {
		t.Fatal("key did not expire")
	}
	c.Do(ctx, "SETEX", "ex", "60", "v")
	if d, _ := c.TTL(ctx, "ex").Result(); d != time.Minute {
		t.Fatal("setex")
	}
	if v, _ := c.GetEx(ctx, "ex", 5*time.Second).Result(); v != "v" {
		t.Fatal("getex")
	}
	if d, _ := c.TTL(ctx, "ex").Result(); d != 5*time.Second {
		t.Fatalf("getex ttl %v", d)
	}
	// SET with KEEPTTL and GET.
	if err := c.SetArgs(ctx, "ex", "w", redis.SetArgs{KeepTTL: true}).Err(); err != nil {
		t.Fatal(err)
	}
	if d, _ := c.TTL(ctx, "ex").Result(); d != 5*time.Second {
		t.Fatal("keepttl")
	}
	if old, _ := c.SetArgs(ctx, "ex", "z", redis.SetArgs{Get: true}).Result(); old != "w" {
		t.Fatalf("SET GET returned %q", old)
	}
	if err := c.SetArgs(ctx, "ex", "z", redis.SetArgs{Mode: "NX"}).Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("SET NX on existing: %v", err)
	}
}

func TestGoRedisPipelineAndConcurrency(t *testing.T) {
	ts := startServer(t, Config{})
	ctx := context.Background()
	c := newClient(t, ts.addr)
	pipe := c.Pipeline()
	for i := range 500 {
		pipe.Set(ctx, fmt.Sprint("p", i), i, 0)
	}
	incr := pipe.Incr(ctx, "ctr")
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if incr.Val() != 1 {
		t.Fatal("pipelined incr")
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if err := c.Incr(ctx, "ctr").Err(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if v, _ := c.Get(ctx, "ctr").Int(); v != 2001 {
		t.Fatalf("ctr=%d", v)
	}
	keys, cursor, err := c.Scan(ctx, 0, "p1*", 1000).Result()
	if err != nil || cursor != 0 || len(keys) != 111 { // p1, p10-p19, p100-p199
		t.Fatalf("scan: %d keys, cursor %d, %v", len(keys), cursor, err)
	}
}

func TestGoRedisInfoAndHello(t *testing.T) {
	ts := startServer(t, Config{NodeID: "node-a"})
	ctx := context.Background()
	c := newClient(t, ts.addr)
	c.Set(ctx, "k", "v", time.Minute)
	info, err := c.Info(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"redis_version:7.2.0", "run_id:node-a", "db0:keys=1,expires=1", "role:master", "maxmemory_policy:allkeys-lru"} {
		if !strings.Contains(info, want) {
			t.Errorf("INFO missing %q", want)
		}
	}
	mem, _ := c.Info(ctx, "memory").Result()
	if strings.Contains(mem, "# Server") || !strings.Contains(mem, "# Memory") {
		t.Fatal("INFO section filter")
	}
	if name, _ := c.ClientGetName(ctx).Result(); name != "" {
		t.Fatalf("client name %q", name)
	}
	cfg, _ := c.ConfigGet(ctx, "maxmemory*").Result()
	if cfg["maxmemory-policy"] != "allkeys-lru" || cfg["maxmemory"] != "0" {
		t.Fatalf("config get %v", cfg)
	}
}

func TestRawProtocol(t *testing.T) {
	ts := startServer(t, Config{})
	r := dialRaw(t, ts.addr)

	r.send("PING\r\n")
	if l := r.line(); l != "+PONG" {
		t.Fatalf("inline ping: %q", l)
	}
	r.send("set greeting \"hello world\"\r\nGET greeting\r\n")
	if l := r.line(); l != "+OK" {
		t.Fatal(l)
	}
	if l := r.line(); l != "$11" || r.line() != "hello world" {
		t.Fatal("inline get")
	}
	r.send("*2\r\n$4\r\nECHO\r\n$3\r\na\nb\r\n")
	if r.line() != "$3" || r.line() != "a" || r.line() != "b" {
		t.Fatal("echo with newline")
	}
	r.send("NOPE x y\r\n")
	if l := r.line(); !strings.HasPrefix(l, "-ERR unknown command 'NOPE', with args beginning with: 'x' 'y'") {
		t.Fatal(l)
	}
	r.send("GET\r\n")
	if l := r.line(); l != "-ERR wrong number of arguments for 'get' command" {
		t.Fatal(l)
	}
	r.send("SET k v EX 0\r\nSET k v NX XX\r\nSET k v EX 10 PX 5\r\nSET k v EX abc\r\n")
	for _, want := range []string{"-ERR invalid expire time in 'set' command", "-ERR syntax error", "-ERR syntax error", "-ERR invalid expire time in 'set' command"} {
		if l := r.line(); l != want {
			t.Fatalf("got %q want %q", l, want)
		}
	}
	r.send("HELLO 3\r\n")
	if l := r.line(); !strings.HasPrefix(l, "-NOPROTO") {
		t.Fatal(l)
	}
	r.send("SELECT 1\r\nSELECT 0\r\n")
	if r.line() != "-ERR DB index is out of range" || r.line() != "+OK" {
		t.Fatal("select")
	}
	r.send("EXPIRE k 10 NX XX\r\n")
	if l := r.line(); !strings.HasPrefix(l, "-ERR NX and XX") {
		t.Fatal(l)
	}
	r.send("QUIT\r\n")
	if r.line() != "+OK" {
		t.Fatal("quit")
	}
	if _, err := r.br.ReadByte(); err == nil {
		t.Fatal("connection should be closed after QUIT")
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	ts := startServer(t, Config{})
	r := dialRaw(t, ts.addr)
	r.send("*1\r\n$abc\r\n")
	if l := r.line(); !strings.HasPrefix(l, "-ERR Protocol error") {
		t.Fatal(l)
	}
	if _, err := r.br.ReadByte(); err == nil {
		t.Fatal("connection should be closed after a protocol error")
	}
}

func TestPipelinedRepliesInOrder(t *testing.T) {
	ts := startServer(t, Config{})
	r := dialRaw(t, ts.addr)
	var b strings.Builder
	for i := range 1000 {
		fmt.Fprintf(&b, "INCR c\r\n")
		_ = i
	}
	r.send(b.String())
	for i := 1; i <= 1000; i++ {
		if l := r.line(); l != fmt.Sprintf(":%d", i) {
			t.Fatalf("reply %d: %q", i, l)
		}
	}
}

func TestReadOnlyRejectsWrites(t *testing.T) {
	ts := startServer(t, Config{})
	ts.srv.SetReadOnly(true)
	c := newClient(t, ts.addr)
	ctx := context.Background()
	if err := c.Set(ctx, "k", "v", 0).Err(); err == nil || !strings.HasPrefix(err.Error(), "READONLY") {
		t.Fatalf("want READONLY, got %v", err)
	}
	if err := c.Get(ctx, "k").Err(); !errors.Is(err, redis.Nil) {
		t.Fatalf("reads must work on a replica: %v", err)
	}
	info, _ := c.Info(ctx, "replication").Result()
	if !strings.Contains(info, "role:slave") {
		t.Fatal("role")
	}
}

type fakeRouter struct{ owner map[string]string }

func (f fakeRouter) Locate(key []byte, _, _ bool) (string, bool) {
	addr := f.owner[string(key)]
	return addr, addr == ""
}

func TestRouterMovedAndCrossSlot(t *testing.T) {
	ts := startServer(t, Config{Router: fakeRouter{owner: map[string]string{"remote": "10.0.0.2:6379", "other": "10.0.0.3:6379"}}})
	r := dialRaw(t, ts.addr)
	r.send("SET local v\r\nGET remote\r\nMGET local remote\r\nMGET remote other\r\nPING\r\n")
	if r.line() != "+OK" {
		t.Fatal("local key")
	}
	if l := r.line(); l != "-MOVED 7111 10.0.0.2:6379" {
		t.Fatalf("got %q", l)
	}
	for range 2 {
		if l := r.line(); !strings.HasPrefix(l, "-CROSSSLOT") {
			t.Fatalf("got %q", l)
		}
	}
	if r.line() != "+PONG" {
		t.Fatal("keyless commands are always served")
	}
}

func TestMaxClients(t *testing.T) {
	ts := startServer(t, Config{MaxClients: 1})
	r := dialRaw(t, ts.addr)
	r.send("PING\r\n")
	if r.line() != "+PONG" {
		t.Fatal("first client")
	}
	r2 := dialRaw(t, ts.addr)
	if l := r2.line(); l != "-ERR max number of clients reached" {
		t.Fatal(l)
	}
}

func TestNoEvictionOOMError(t *testing.T) {
	st := store.New(store.Config{MaxMemory: 200, Policy: store.NoEviction})
	ts := startServer(t, Config{Store: st})
	c := newClient(t, ts.addr)
	err := c.Set(context.Background(), "k", strings.Repeat("x", 500), 0).Err()
	if err == nil || !strings.HasPrefix(err.Error(), "OOM") {
		t.Fatalf("want OOM, got %v", err)
	}
}

func TestCloseDisconnectsClients(t *testing.T) {
	st := store.New(store.Config{})
	srv := New(Config{Store: st})
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	done := make(chan error, 1)
	go func() { done <- srv.Serve(l) }()
	r := dialRaw(t, l.Addr().String())
	r.send("PING\r\n")
	r.line()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := srv.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("Serve returned %v", err)
	}
	if _, err := r.br.ReadByte(); err == nil {
		t.Fatal("client still connected")
	}
}

// TestRedisCLI drives the server with the real redis-cli binary when it is
// installed (CI installs redis-tools).
func TestRedisCLI(t *testing.T) {
	cli, err := exec.LookPath("redis-cli")
	if err != nil {
		t.Skip("redis-cli not installed")
	}
	ts := startServer(t, Config{})
	host, port, _ := net.SplitHostPort(ts.addr)
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command(cli, append([]string{"-h", host, "-p", port}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("redis-cli %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	if got := run("SET", "cli", "hello"); got != "OK" {
		t.Fatalf("SET: %q", got)
	}
	if got := run("GET", "cli"); got != "hello" {
		t.Fatalf("GET: %q", got)
	}
	if got := run("INCR", "visits"); got != "1" {
		t.Fatalf("INCR: %q", got)
	}
	if got := run("EXPIRE", "cli", "100"); got != "1" {
		t.Fatalf("EXPIRE: %q", got)
	}
	if got := run("TTL", "cli"); got != "100" {
		t.Fatalf("TTL: %q", got)
	}
	if got := run("--scan", "--pattern", "vis*"); got != "visits" {
		t.Fatalf("--scan: %q", got)
	}
	if got := run("DBSIZE"); got != "2" {
		t.Fatalf("DBSIZE: %q", got)
	}
	// Interactive mode reads commands from stdin.
	cmd := exec.Command(cli, "-h", host, "-p", port)
	cmd.Stdin = strings.NewReader("SET a 1\nINCRBY a 9\nGET a\n")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "10") {
		t.Fatalf("stdin mode: %v\n%s", err, out)
	}
}

// A connection that is accepted while the server closes must not keep it open.
func TestConnectionAcceptedDuringClose(t *testing.T) {
	s := New(Config{Store: store.New(store.Config{}), MaxClients: 10})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	ours, theirs := net.Pipe()
	defer theirs.Close()
	s.handle(ours)
	_ = theirs.SetReadDeadline(time.Now().Add(time.Second))
	if _, err := theirs.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Errorf("read: %v, want the end of the connection", err)
	}
	if n := s.ClientCount(); n != 0 {
		t.Errorf("%d connections", n)
	}
}
