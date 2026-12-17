package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/config"
	"github.com/mananbatraa/distributed-cache/internal/node"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

func startNode(t *testing.T) string {
	t.Helper()
	n, err := node.Start(&config.Config{
		Addr: "127.0.0.1:0", NodeID: "n1", Shard: "s1", Role: "primary", Cluster: true,
		Shards: 8, VNodes: 32, MaxClients: 1000, Policy: store.AllKeysLRU,
		GossipInterval: 50 * time.Millisecond, FailTimeout: time.Second,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Kill)
	return n.Config.AdvertiseAddr
}

func TestBenchAgainstANodeJSON(t *testing.T) {
	addr := startNode(t)
	var out bytes.Buffer
	err := run([]string{"-seeds", addr, "-duration", "0", "-requests", "3000", "-clients", "4",
		"-keys", "200", "-read", "0.75", "-zipf", "1.2", "-json", "-label", "test"}, &out)
	if err != nil {
		t.Fatal(err)
	}
	var s Summary
	if err := json.Unmarshal(out.Bytes(), &s); err != nil {
		t.Fatalf("bad JSON %q: %v", out.String(), err)
	}
	if s.Label != "test" || s.Shards != 1 || s.Ops != 3000 || s.Errors != 0 {
		t.Fatalf("summary %+v", s)
	}
	// Every key was prefilled, so every GET hits.
	if s.HitRatio != 1 || s.OpsPerSec <= 0 || s.P50us <= 0 || s.P99us < s.P50us || s.MaxUs < s.P999us {
		t.Fatalf("implausible summary %+v", s)
	}
}

func TestBenchTextOutput(t *testing.T) {
	addr := startNode(t)
	var out bytes.Buffer
	if err := run([]string{"-seeds", addr, "-duration", "0", "-requests", "500", "-prefill=false"}, &out); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"shards=1", "500 ops", "all  p50", "GET  p50", "SET  p50"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output lacks %q:\n%s", want, out.String())
		}
	}
}

func TestBenchRejectsBadFlags(t *testing.T) {
	if err := run([]string{"-read", "2", "-seeds", "127.0.0.1:1"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected an error")
	}
	if err := run([]string{"-no-such-flag"}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected a flag error")
	}
}
