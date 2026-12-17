package metrics

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/mananbatraa/distributed-cache/internal/replication"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

func scrape(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("status %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	return string(body)
}

func TestCommandCountersAndLatency(t *testing.T) {
	m := New("n1", Sources{})
	m.Command("get", 10*time.Microsecond)
	m.Command("get", 20*time.Microsecond)
	m.Command("set", time.Millisecond)
	if got := testutil.ToFloat64(m.commands.WithLabelValues("get")); got != 2 {
		t.Fatalf("get count = %v, want 2", got)
	}
	m.ConnOpened()
	m.Rejected()
	body := scrape(t, m)
	for _, want := range []string{
		`dcache_commands_total{cmd="set",node="n1"} 1`,
		`dcache_command_duration_seconds_count{cmd="get",node="n1"} 2`,
		`dcache_connections_received_total{node="n1"} 1`,
		`dcache_rejected_connections_total{node="n1"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
}

func TestStoreAndReplicationGaugesAreReadAtScrape(t *testing.T) {
	repl := replication.New(replication.Config{})
	st := store.New(store.Config{Shards: 2, OnEffect: repl.Publish})
	m := New("n1", Sources{Store: st, Replication: repl, Clients: func() int { return 3 }})
	for _, k := range []string{"a", "b", "c"} {
		if _, err := st.Set(k, []byte("v"), store.SetOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	st.Get("a")
	st.Get("missing")
	body := scrape(t, m)
	for _, want := range []string{
		`dcache_keys{node="n1"} 3`,
		`dcache_connected_clients{node="n1"} 3`,
		`dcache_replication_connected_replicas{node="n1"} 0`,
		`dcache_replication_offset_bytes{node="n1"} 0`,
		`dcache_replication_full_syncs_total{node="n1"} 0`,
		`dcache_replication_served_partial_syncs_total{node="n1"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("scrape lacks %q", want)
		}
	}
	problems, err := testutil.GatherAndLint(m.Registry())
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Errorf("metric lint: %s: %s", p.Metric, p.Text)
	}
}
