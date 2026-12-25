// Package node assembles a dcache process: store, RESP server,
// replication, optional cluster membership and the metrics endpoint. The
// binary and the integration tests both start nodes through it.
package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/clock"
	"github.com/mananbatraa/distributed-cache/internal/cluster"
	"github.com/mananbatraa/distributed-cache/internal/config"
	"github.com/mananbatraa/distributed-cache/internal/metrics"
	"github.com/mananbatraa/distributed-cache/internal/replication"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Node is a running dcache instance.
type Node struct {
	Config      *config.Config
	Store       *store.Store
	Server      *server.Server
	Replication *replication.Manager
	Cluster     *cluster.Cluster // nil in standalone mode
	Metrics     *metrics.Metrics

	log        *slog.Logger
	listener   net.Listener
	metricsSrv *http.Server
	metricsLn  net.Listener
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	stopOnce   sync.Once
	clock      *clock.Coarse
}

// Start builds and starts a node. If cfg.Addr ends in ":0" a free port is
// chosen; with cluster mode and no advertised address, the real listening
// address is advertised.
func Start(cfg *config.Config, log *slog.Logger) (*Node, error) {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	log = log.With("node", cfg.NodeID)
	n := &Node{Config: cfg, log: log}
	backlog := int(cfg.ReplBacklog)
	if backlog == 0 {
		backlog = -1 // disabled
	}
	n.Replication = replication.New(replication.Config{Logger: log, ClusterManaged: cfg.Cluster, BacklogSize: backlog})
	n.clock = clock.NewCoarse(clock.DefaultResolution)
	n.Store = store.New(store.Config{
		Now:       n.clock.NowMilli,
		Shards:    cfg.Shards,
		MaxMemory: cfg.MaxMemory,
		Policy:    cfg.Policy,
		OnEffect:  n.Replication.Publish,
	})
	n.Metrics = metrics.New(cfg.NodeID, metrics.Sources{
		Store:       n.Store,
		Cluster:     func() *cluster.Cluster { return n.Cluster },
		Replication: n.Replication,
		Clients:     func() int { return n.Server.ClientCount() },
	})
	n.Server = server.New(server.Config{
		Store:      n.Store,
		Observer:   n.Metrics,
		Logger:     log,
		MaxClients: cfg.MaxClients,
		NodeID:     cfg.NodeID,
		InfoExtra:  n.infoExtra,
	})
	n.Replication.Attach(n.Store, n.Server)

	l, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", cfg.Addr, err)
	}
	n.listener = l
	if cfg.Cluster && cfg.AdvertiseAddr == "" {
		cfg.AdvertiseAddr = l.Addr().String()
	}

	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel

	if cfg.Cluster {
		role := cluster.Role(cfg.Role)
		if role == cluster.Replica {
			n.Replication.BecomeReplica("")
		}
		n.Cluster, err = cluster.New(cluster.Config{
			Self:           cluster.Member{ID: cfg.NodeID, Addr: cfg.AdvertiseAddr, Shard: cfg.Shard, Role: role},
			Seeds:          cfg.Seeds,
			VNodes:         cfg.VNodes,
			GossipInterval: cfg.GossipInterval,
			FailTimeout:    cfg.FailTimeout,
			Logger:         log,
			ReplPosition: func() cluster.Position {
				id, offset, from := n.Replication.Progress()
				return cluster.Position{ReplID: id, Offset: offset, Primary: from.Primary, Epoch: from.Epoch}
			},
			OnHandover: n.Replication.Quiesce,
			OnEvacuate: n.Replication.Refuse,
			OnRole: func(r cluster.Role, primary cluster.Member) {
				if r == cluster.Primary {
					n.Replication.BecomePrimary()
				} else {
					n.Replication.BecomeReplicaOf(primary.Addr, replication.Term{Primary: primary.ID, Epoch: primary.Epoch})
				}
			},
		}, n.Server, n.Store)
		if err != nil {
			cancel()
			_ = l.Close()
			return nil, err
		}
	} else if cfg.ReplicaOf != "" {
		n.Replication.Follow(cfg.ReplicaOf)
	}

	if cfg.MetricsAddr != "" {
		ml, err := net.Listen("tcp", cfg.MetricsAddr)
		if err != nil {
			cancel()
			_ = l.Close()
			return nil, fmt.Errorf("metrics listen %s: %w", cfg.MetricsAddr, err)
		}
		mux := http.NewServeMux()
		mux.Handle("/metrics", n.Metrics.Handler())
		mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("ok\n"))
		})
		n.metricsLn = ml
		n.metricsSrv = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		n.goRun(func() { _ = n.metricsSrv.Serve(ml) })
	}

	n.goRun(func() { n.clock.Run(ctx) })
	n.goRun(func() { n.Store.Run(ctx) })
	n.goRun(func() {
		if err := n.Server.Serve(l); err != nil {
			log.Error("server stopped", "err", err)
		}
	})
	if n.Cluster != nil {
		n.goRun(func() { n.Cluster.Run(ctx) })
	}
	log.Info("dcache started", "addr", l.Addr().String(), "cluster", cfg.Cluster,
		"maxmemory", cfg.MaxMemory, "policy", cfg.Policy.String())
	return n, nil
}

func (n *Node) goRun(f func()) {
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		f()
	}()
}

// Addr is the address the RESP server listens on.
func (n *Node) Addr() string { return n.listener.Addr().String() }

// MetricsAddr is the metrics listener address, or "".
func (n *Node) MetricsAddr() string {
	if n.metricsLn == nil {
		return ""
	}
	return n.metricsLn.Addr().String()
}

func (n *Node) infoExtra(section string) []string {
	switch section {
	case "replication":
		return n.Replication.Info()
	case "cluster":
		if n.Cluster == nil {
			return nil
		}
		v := n.Cluster.View()
		st := n.Cluster.Stats()
		return []string{
			"cluster_shards:" + strconv.Itoa(v.Ring.Len()),
			"cluster_alive_members:" + strconv.Itoa(len(v.Alive)),
			"cluster_shard:" + v.Self.Shard,
			"cluster_role:" + string(v.Self.Role),
			"cluster_keys_migrated:" + strconv.FormatUint(st.KeysMigrated, 10),
		}
	}
	return nil
}

// Shutdown leaves the cluster gracefully (handing off keys or the shard),
// then stops everything.
func (n *Node) Shutdown(ctx context.Context) error {
	var errs []error
	if n.Cluster != nil {
		if err := n.Cluster.Leave(ctx); err != nil {
			errs = append(errs, fmt.Errorf("leave cluster: %w", err))
		}
	}
	errs = append(errs, n.stop(ctx))
	return errors.Join(errs...)
}

// Kill stops the node abruptly, without telling the cluster: peers detect
// the failure by heartbeat timeout. Tests use it to simulate a crash.
func (n *Node) Kill() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = n.stop(ctx)
}

func (n *Node) stop(ctx context.Context) error {
	var err error
	n.stopOnce.Do(func() {
		n.cancel()
		n.Replication.Close()
		err = n.Server.Close(ctx)
		if n.metricsSrv != nil {
			_ = n.metricsSrv.Shutdown(ctx)
		}
		done := make(chan struct{})
		go func() { n.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-ctx.Done():
			err = errors.Join(err, ctx.Err())
		}
	})
	return err
}
