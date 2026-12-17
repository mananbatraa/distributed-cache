// Package metrics exposes dcache internals to Prometheus. Per-command
// counters and latency histograms are updated on the request path; store,
// cluster and replication figures are read from their Stats at scrape
// time, so they cost nothing between scrapes.
package metrics

import (
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mananbatraa/distributed-cache/internal/cluster"
	"github.com/mananbatraa/distributed-cache/internal/replication"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Sources are read at scrape time; nil fields are skipped.
type Sources struct {
	Store       *store.Store
	Cluster     func() *cluster.Cluster
	Replication *replication.Manager
	Clients     func() int
}

// Metrics owns a registry and implements server.Observer.
type Metrics struct {
	reg      *prometheus.Registry
	commands *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	conns    prometheus.Counter
	rejected prometheus.Counter
	cache    sync.Map // command name -> *cmdMetrics
	sources  Sources
}

type cmdMetrics struct {
	count prometheus.Counter
	lat   prometheus.Observer
}

// New creates the registry. nodeID is attached as a constant label.
func New(nodeID string, src Sources) *Metrics {
	reg := prometheus.NewRegistry()
	labels := prometheus.Labels{"node": nodeID}
	m := &Metrics{
		reg: reg,
		commands: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dcache_commands_total", Help: "Commands processed, by command.", ConstLabels: labels,
		}, []string{"cmd"}),
		latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "dcache_command_duration_seconds", Help: "Command execution time inside the server, by command.",
			ConstLabels: labels,
			Buckets:     []float64{5e-6, 1e-5, 2.5e-5, 5e-5, 1e-4, 2.5e-4, 5e-4, 1e-3, 5e-3, 2.5e-2, 0.1},
		}, []string{"cmd"}),
		conns: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dcache_connections_received_total", Help: "Client connections accepted.", ConstLabels: labels,
		}),
		rejected: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dcache_rejected_connections_total", Help: "Connections refused because of maxclients.", ConstLabels: labels,
		}),
		sources: src,
	}
	reg.MustRegister(m.commands, m.latency, m.conns, m.rejected,
		&collector{src: src, labels: labels},
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Registry exposes the registry (tests).
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Handler serves /metrics.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

func (m *Metrics) forCmd(name string) *cmdMetrics {
	if v, ok := m.cache.Load(name); ok {
		return v.(*cmdMetrics)
	}
	cm := &cmdMetrics{count: m.commands.WithLabelValues(name), lat: m.latency.WithLabelValues(name)}
	v, _ := m.cache.LoadOrStore(name, cm)
	return v.(*cmdMetrics)
}

// Command implements server.Observer.
func (m *Metrics) Command(name string, d time.Duration) {
	cm := m.forCmd(name)
	cm.count.Inc()
	cm.lat.Observe(d.Seconds())
}

// ConnOpened implements server.Observer.
func (m *Metrics) ConnOpened() { m.conns.Inc() }

// ConnClosed implements server.Observer.
func (m *Metrics) ConnClosed() {}

// Rejected implements server.Observer.
func (m *Metrics) Rejected() { m.rejected.Inc() }

type collector struct {
	src    Sources
	labels prometheus.Labels
}

func (c *collector) desc(name, help string, extra ...string) *prometheus.Desc {
	return prometheus.NewDesc(name, help, extra, c.labels)
}

// Describe is intentionally empty: this is an "unchecked" collector whose
// metric set depends on which sources are configured.
func (c *collector) Describe(chan<- *prometheus.Desc) {}

func (c *collector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(name, help string, v float64) {
		ch <- prometheus.MustNewConstMetric(c.desc(name, help), prometheus.GaugeValue, v)
	}
	counter := func(name, help string, v float64) {
		ch <- prometheus.MustNewConstMetric(c.desc(name, help), prometheus.CounterValue, v)
	}
	if c.src.Clients != nil {
		gauge("dcache_connected_clients", "Open client connections.", float64(c.src.Clients()))
	}
	if s := c.src.Store; s != nil {
		st := s.Stats()
		gauge("dcache_keys", "Keys in the keyspace.", float64(st.Keys))
		gauge("dcache_keys_with_ttl", "Keys that have a TTL.", float64(st.KeysWithTTL))
		gauge("dcache_used_memory_bytes", "Approximate bytes used by keys, values and per-entry overhead.", float64(st.UsedBytes))
		gauge("dcache_maxmemory_bytes", "Configured memory limit (0 = unlimited).", float64(st.MaxMemory))
		counter("dcache_keyspace_hits_total", "Reads that found their key.", float64(st.Hits))
		counter("dcache_keyspace_misses_total", "Reads that did not find their key.", float64(st.Misses))
		counter("dcache_evicted_keys_total", "Keys evicted to respect maxmemory.", float64(st.Evicted))
		counter("dcache_expired_keys_total", "Keys removed because their TTL passed.", float64(st.Expired))
	}
	if c.src.Cluster != nil {
		if cl := c.src.Cluster(); cl != nil {
			v := cl.View()
			st := cl.Stats()
			gauge("dcache_cluster_alive_members", "Alive cluster members seen by this node.", float64(len(v.Alive)))
			gauge("dcache_cluster_shards", "Shards on the hash ring.", float64(v.Ring.Len()))
			isPrimary := 0.0
			if v.IsPrimary() {
				isPrimary = 1
			}
			gauge("dcache_cluster_is_primary", "1 if this node is its shard's primary.", isPrimary)
			counter("dcache_cluster_keys_migrated_total", "Keys handed to their new owner during rebalancing.", float64(st.KeysMigrated))
			counter("dcache_cluster_migrate_errors_total", "Failed migration batches.", float64(st.MigrateErrors))
			counter("dcache_cluster_failovers_total", "Times this node promoted itself to primary.", float64(st.Failovers))
			counter("dcache_cluster_view_changes_total", "Cluster layout changes observed.", float64(st.ViewChanges))
			counter("dcache_cluster_gossip_errors_total", "Failed gossip exchanges.", float64(st.GossipErrors))
		}
	}
	if r := c.src.Replication; r != nil {
		st := r.Stats()
		gauge("dcache_replication_connected_replicas", "Replicas streaming from this node.", float64(st.Replicas))
		gauge("dcache_replication_max_lag_bytes", "Largest unacknowledged stream backlog among replicas.", float64(st.MaxLagByte))
		up := 0.0
		if st.LinkUp {
			up = 1
		}
		if st.Following {
			gauge("dcache_replication_link_up", "1 if this replica is in sync with its primary.", up)
			gauge("dcache_replication_applied_bytes", "Replication stream offset applied by this replica.", float64(st.Applied))
		} else {
			gauge("dcache_replication_offset_bytes", "Replication stream bytes produced by this primary (master_repl_offset).", float64(st.Offset))
		}
		counter("dcache_replication_full_syncs_total", "Full resynchronisations performed as a replica.", float64(st.FullSyncs))
		counter("dcache_replication_partial_syncs_total", "Reconnects that continued from the primary's backlog, as a replica.", float64(st.PartialSyncs))
		counter("dcache_replication_served_full_syncs_total", "Full syncs this primary served to replicas.", float64(st.ServedFull))
		counter("dcache_replication_served_partial_syncs_total", "Partial resyncs this primary served from its backlog.", float64(st.ServedPartial))
	}
}
