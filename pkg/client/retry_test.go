package client_test

import (
	"context"
	"encoding/json"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/cluster"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
	"github.com/mananbatraa/distributed-cache/pkg/client"
)

// scripted is a RESP server whose GET answers come from a function, for
// driving the SDK's redirect and retry paths deterministically.
type scripted struct {
	addr string
	gets atomic.Int64
}

// startScripted serves GET with reply(n) for the n-th GET (from 1); a reply
// starting with "-" is sent as an error, anything else as a bulk string.
// DCACHE.TOPOLOGY reports a one-shard cluster whose primary is this server.
func startScripted(t *testing.T, reply func(n int64) string) *scripted {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &scripted{addr: l.Addr().String()}
	srv := server.New(server.Config{Store: store.New(store.Config{})})
	srv.Register(&server.Command{Name: "get", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1,
		Handler: func(c *server.Conn, _ [][]byte) {
			r := reply(s.gets.Add(1))
			if msg, ok := strings.CutPrefix(r, "-"); ok {
				c.W().Error(msg)
				return
			}
			c.W().BulkString(r)
		}})
	srv.Register(&server.Command{Name: "dcache.topology", Arity: 1,
		Handler: func(c *server.Conn, _ [][]byte) {
			out, _ := json.Marshal(cluster.Topology{VNodes: 16,
				Primaries: map[string]cluster.Member{"s": {ID: "n", Addr: s.addr, Shard: "s", Role: cluster.Primary}}})
			c.W().Bulk(out)
		}})
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Close(ctx)
	})
	return s
}

func newSDK(t *testing.T, seed string, maxRetries int) *client.Client {
	t.Helper()
	c, err := client.New(context.Background(), client.Options{Seeds: []string{seed}, MaxRetries: maxRetries, RefreshInterval: -1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestFollowsChainedRedirects(t *testing.T) {
	// A -> MOVED B -> MOVED C -> value, as when a slot moves twice during
	// a failover and the client's view lags both moves.
	cSrv := startScripted(t, func(int64) string { return "found" })
	bSrv := startScripted(t, func(int64) string { return "-MOVED 1 " + cSrv.addr })
	aSrv := startScripted(t, func(int64) string { return "-MOVED 1 " + bSrv.addr })

	sdk := newSDK(t, aSrv.addr, 0)
	v, err := sdk.Get(context.Background(), "k")
	if err != nil || string(v) != "found" {
		t.Fatalf("Get = %q, %v", v, err)
	}
	if st := sdk.Stats(); st.Redirects != 2 || st.Retries != 2 {
		t.Fatalf("stats %+v, want 2 redirects and 2 retries", st)
	}
}

func TestGivesUpAfterMaxRetries(t *testing.T) {
	var bAddr string
	a := startScripted(t, func(int64) string { return "-MOVED 1 " + bAddr })
	b := startScripted(t, func(int64) string { return "-MOVED 1 " + a.addr })
	bAddr = b.addr

	sdk := newSDK(t, a.addr, 3)
	_, err := sdk.Get(context.Background(), "k")
	if err == nil || !strings.HasPrefix(err.Error(), "MOVED") {
		t.Fatalf("err = %v, want the last MOVED", err)
	}
	if n := a.gets.Load() + b.gets.Load(); n != 4 {
		t.Fatalf("%d attempts, want 1 + 3 retries", n)
	}
}

func TestRetriesTransientErrorsWithBackoff(t *testing.T) {
	s := startScripted(t, func(n int64) string {
		if n <= 2 {
			return "-CLUSTERDOWN The cluster has no node for this key"
		}
		return "ok"
	})
	sdk := newSDK(t, s.addr, 0)
	start := time.Now()
	v, err := sdk.Get(context.Background(), "k")
	if err != nil || string(v) != "ok" {
		t.Fatalf("Get = %q, %v", v, err)
	}
	if el := time.Since(start); el < 30*time.Millisecond {
		t.Fatalf("retried after %v; want 10ms + 20ms backoff", el)
	}
	if st := sdk.Stats(); st.Retries != 2 || st.Redirects != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestNegativeMaxRetriesDisablesRetries(t *testing.T) {
	s := startScripted(t, func(int64) string { return "-CLUSTERDOWN down" })
	sdk := newSDK(t, s.addr, -1)
	if _, err := sdk.Get(context.Background(), "k"); err == nil || !strings.HasPrefix(err.Error(), "CLUSTERDOWN") {
		t.Fatalf("err = %v", err)
	}
	if n := s.gets.Load(); n != 1 {
		t.Fatalf("%d attempts, want 1", n)
	}
}

func TestOtherServerErrorsAreNotRetried(t *testing.T) {
	s := startScripted(t, func(int64) string { return "-WRONGTYPE nope" })
	sdk := newSDK(t, s.addr, 0)
	if _, err := sdk.Get(context.Background(), "k"); err == nil || !strings.HasPrefix(err.Error(), "WRONGTYPE") {
		t.Fatalf("err = %v", err)
	}
	if n := s.gets.Load(); n != 1 {
		t.Fatalf("%d attempts, want 1", n)
	}
}

func TestRetryStopsWhenContextEnds(t *testing.T) {
	s := startScripted(t, func(int64) string { return "-CLUSTERDOWN down" })
	sdk := newSDK(t, s.addr, 50)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := sdk.Get(ctx, "k"); err == nil {
		t.Fatal("expected an error")
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("Get kept retrying for %v after its context ended", el)
	}
}
