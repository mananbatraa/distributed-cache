// Package replication streams a primary's keyspace to its replicas.
//
// A replica connects, sends PSYNC and receives a full snapshot followed by
// a live stream of changes, all encoded as ordinary RESP commands (SET with
// an absolute PXAT expiry, DEL), so the stream is easy to inspect.
//
// Consistency of the snapshot/stream splice comes from the store's
// per-shard effect sequence numbers: the primary registers the replica's
// stream buffer first, then snapshots shard by shard, remembering each
// shard's sequence number at the moment of its copy. Buffered effects with
// a sequence number at or below that are already contained in the
// snapshot and are skipped; everything after is applied in order. Writes
// never pause while a snapshot is taken.
//
// Replicas acknowledge the number of stream bytes they have applied every
// second (REPLCONF ACK), which the primary reports as replication lag. A
// replica that falls more than OutputLimit bytes behind is disconnected
// and resynchronises, like Redis' client-output-buffer-limit for replicas.
package replication

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/resp"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Config configures a Manager.
type Config struct {
	OutputLimit  int64         // bytes buffered per replica before it is dropped (default 64 MiB)
	PingInterval time.Duration // primary -> replica heartbeat and replica ACK period (default 1s)
	Logger       *slog.Logger
	// ClusterManaged disables REPLICAOF: in cluster mode roles follow the
	// cluster's failover decisions.
	ClusterManaged bool
}

// Manager plays both sides: it serves PSYNC to replicas and, when told to
// follow a primary, runs the replica loop.
type Manager struct {
	cfg    Config
	store  *store.Store
	srv    *server.Server
	log    *slog.Logger
	replID string

	nReplicas atomic.Int32
	mu        sync.Mutex
	streams   map[*stream]struct{}

	followMu     sync.Mutex
	followCancel context.CancelFunc
	followDone   chan struct{}
	primaryAddr  string

	isReplica     atomic.Bool
	linkUp        atomic.Bool
	syncing       atomic.Bool
	appliedOffset atomic.Int64
	fullSyncs     atomic.Uint64
	lastIO        atomic.Int64 // unix ms of last byte from primary
}

// New creates a manager. Call Attach once the store and server exist; the
// store must be created with OnEffect set to the manager's Publish.
func New(cfg Config) *Manager {
	if cfg.OutputLimit <= 0 {
		cfg.OutputLimit = 64 << 20
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	id := make([]byte, 20)
	_, _ = rand.Read(id)
	return &Manager{cfg: cfg, log: cfg.Logger, replID: hex.EncodeToString(id), streams: map[*stream]struct{}{}}
}

// Attach wires the manager to the store and server and registers PSYNC,
// REPLCONF and REPLICAOF.
func (m *Manager) Attach(st *store.Store, srv *server.Server) {
	m.store, m.srv = st, srv
	srv.Register(&server.Command{Name: "psync", Arity: 3, Handler: m.cmdPsync})
	srv.Register(&server.Command{Name: "sync", Arity: 1, Handler: m.cmdPsync})
	srv.Register(&server.Command{Name: "replconf", Arity: -2, Handler: cmdReplconf})
	srv.Register(&server.Command{Name: "replicaof", Arity: 3, Handler: m.cmdReplicaof})
	srv.Register(&server.Command{Name: "slaveof", Arity: 3, Handler: m.cmdReplicaof})
	srv.Register(&server.Command{Name: "role", Arity: 1, Handler: m.cmdRole})
}

// Publish is the store's OnEffect hook. It runs under a shard lock, so it
// only appends to per-replica buffers.
func (m *Manager) Publish(e store.Effect) {
	if m.nReplicas.Load() == 0 {
		return
	}
	m.mu.Lock()
	for s := range m.streams {
		s.push(e)
	}
	m.mu.Unlock()
}

// ---- primary side ----

type stream struct {
	m       *Manager
	nc      net.Conn
	addr    string
	mu      sync.Mutex
	buf     []store.Effect
	bytes   int64
	over    bool
	notify  chan struct{}
	sent    atomic.Int64
	acked   atomic.Int64
	ackTime atomic.Int64
	synced  atomic.Bool
	closed  chan struct{}
	once    sync.Once
}

func effectSize(e store.Effect) int64 { return int64(len(e.Key) + len(e.Val) + 48) }

func (s *stream) push(e store.Effect) {
	s.mu.Lock()
	if !s.over {
		s.bytes += effectSize(e)
		if s.bytes > s.m.cfg.OutputLimit {
			s.over = true
			s.buf = nil
		} else {
			s.buf = append(s.buf, e)
		}
	}
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
}

func (s *stream) take() ([]store.Effect, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, over := s.buf, s.over
	s.buf, s.bytes = nil, 0
	return b, over
}

func (s *stream) close() {
	s.once.Do(func() {
		close(s.closed)
		_ = s.nc.Close()
	})
}

type countingWriter struct {
	w io.Writer
	n *atomic.Int64
}

func (c countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n.Add(int64(n))
	return n, err
}

func (m *Manager) cmdPsync(c *server.Conn, _ [][]byte) {
	if m.srv.ReadOnly() {
		c.W().Error("ERR this node is a replica: chained replication is not supported")
		return
	}
	nc, r, w := c.Hijack()
	w.SimpleString(fmt.Sprintf("FULLRESYNC %s 0", m.replID))
	if err := w.Flush(); err != nil {
		_ = nc.Close()
		return
	}
	s := &stream{m: m, nc: nc, addr: nc.RemoteAddr().String(), notify: make(chan struct{}, 1), closed: make(chan struct{})}
	s.ackTime.Store(time.Now().UnixMilli())
	// Register before snapshotting so no effect is missed.
	m.mu.Lock()
	m.streams[s] = struct{}{}
	m.mu.Unlock()
	m.nReplicas.Add(1)
	m.log.Info("replica connected, starting full sync", "replica", s.addr)
	go m.readAcks(s, r)
	go m.feed(s)
}

func (m *Manager) dropStream(s *stream) {
	s.close()
	m.mu.Lock()
	if _, ok := m.streams[s]; ok {
		delete(m.streams, s)
		m.nReplicas.Add(-1)
	}
	m.mu.Unlock()
}

func (m *Manager) readAcks(s *stream, r *resp.Reader) {
	defer m.dropStream(s)
	for {
		args, err := r.ReadCommand()
		if err != nil {
			return
		}
		if len(args) == 3 && strings.EqualFold(string(args[0]), "replconf") && strings.EqualFold(string(args[1]), "ack") {
			if n, err := strconv.ParseInt(string(args[2]), 10, 64); err == nil {
				s.acked.Store(n)
				s.ackTime.Store(time.Now().UnixMilli())
			}
		}
	}
}

func writeEffect(w *resp.Writer, e store.Effect) {
	switch e.Kind {
	case store.EffectSet:
		if e.ExpireAt != 0 {
			w.Command([]byte("SET"), []byte(e.Key), e.Val, []byte("PXAT"), []byte(strconv.FormatInt(e.ExpireAt, 10)))
		} else {
			w.Command([]byte("SET"), []byte(e.Key), e.Val)
		}
	case store.EffectDel:
		w.Command([]byte("DEL"), []byte(e.Key))
	}
}

func (m *Manager) feed(s *stream) {
	defer m.dropStream(s)
	w := resp.NewWriter(countingWriter{w: s.nc, n: &s.sent})
	seqs := make([]uint64, m.store.ShardCount())
	for i := range seqs {
		items, seq := m.store.SnapshotShard(i)
		seqs[i] = seq
		for _, it := range items {
			writeEffect(w, store.Effect{Kind: store.EffectSet, Key: it.Key, Val: it.Val, ExpireAt: it.ExpireAt})
		}
		if w.Err() != nil {
			return
		}
	}
	w.Command([]byte("DCACHE.SYNCED"))
	if w.Flush() != nil {
		return
	}
	s.synced.Store(true)
	m.log.Info("replica full sync sent", "replica", s.addr, "bytes", s.sent.Load())
	ping := time.NewTicker(m.cfg.PingInterval)
	defer ping.Stop()
	for {
		select {
		case <-s.closed:
			return
		case <-s.notify:
		case <-ping.C:
			w.Command([]byte("PING"))
		}
		batch, over := s.take()
		if over {
			m.log.Warn("replica too far behind, disconnecting", "replica", s.addr, "limit", m.cfg.OutputLimit)
			return
		}
		for _, e := range batch {
			if e.Seq > seqs[e.Shard] {
				writeEffect(w, e)
			}
		}
		_ = s.nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if w.Flush() != nil {
			return
		}
	}
}

func cmdReplconf(c *server.Conn, _ [][]byte) { c.W().OK() }

// ReplicaInfo describes one connected replica.
type ReplicaInfo struct {
	Addr      string
	Synced    bool
	SentBytes int64
	AckBytes  int64
	LagMillis int64
}

// Replicas lists connected replicas.
func (m *Manager) Replicas() []ReplicaInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ReplicaInfo, 0, len(m.streams))
	now := time.Now().UnixMilli()
	for s := range m.streams {
		out = append(out, ReplicaInfo{
			Addr: s.addr, Synced: s.synced.Load(), SentBytes: s.sent.Load(),
			AckBytes: s.acked.Load(), LagMillis: now - s.ackTime.Load(),
		})
	}
	return out
}

// ---- replica side ----

// Follow makes this node a replica of addr: writes are rejected, maxmemory
// is ignored and the keyspace mirrors the primary. An empty addr stops
// following and makes the node writable again (promotion).
func (m *Manager) Follow(addr string) {
	m.setRole(addr != "", addr)
}

// BecomeReplica makes the node a read-only replica. addr may be empty while
// the cluster has no primary for the shard yet: the node then stays
// read-only without following anyone.
func (m *Manager) BecomeReplica(addr string) { m.setRole(true, addr) }

// BecomePrimary stops following and makes the node writable.
func (m *Manager) BecomePrimary() { m.setRole(false, "") }

func (m *Manager) setRole(replica bool, addr string) {
	m.followMu.Lock()
	defer m.followMu.Unlock()
	if m.followCancel != nil {
		m.followCancel()
		<-m.followDone
		m.followCancel = nil
	}
	m.primaryAddr = addr
	m.isReplica.Store(replica)
	m.linkUp.Store(false)
	if !replica {
		m.srv.SetReadOnly(false)
		m.store.SetIgnoreMaxMemory(false)
		m.log.Info("node is a primary")
		return
	}
	m.srv.SetReadOnly(true)
	m.store.SetIgnoreMaxMemory(true)
	// Drop our own replicas: chained replication is not supported.
	m.mu.Lock()
	for s := range m.streams {
		s.close()
	}
	m.mu.Unlock()
	if addr == "" {
		m.log.Info("node is a replica waiting for a primary")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.followCancel = cancel
	m.followDone = make(chan struct{})
	go func() {
		defer close(m.followDone)
		m.followLoop(ctx, addr)
	}()
}

// PrimaryAddr is the primary being followed, or "".
func (m *Manager) PrimaryAddr() string {
	m.followMu.Lock()
	defer m.followMu.Unlock()
	return m.primaryAddr
}

// Close stops following and disconnects replicas.
func (m *Manager) Close() {
	m.followMu.Lock()
	if m.followCancel != nil {
		m.followCancel()
		<-m.followDone
		m.followCancel = nil
	}
	m.followMu.Unlock()
	m.mu.Lock()
	for s := range m.streams {
		s.close()
	}
	m.mu.Unlock()
}

func (m *Manager) followLoop(ctx context.Context, addr string) {
	backoff := 100 * time.Millisecond
	for {
		err := m.syncOnce(ctx, addr)
		m.linkUp.Store(false)
		m.syncing.Store(false)
		if ctx.Err() != nil {
			return
		}
		m.log.Warn("replication link down, retrying", "primary", addr, "err", err, "in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

type countingReader struct {
	r io.Reader
	n *atomic.Int64
}

func (c countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func (m *Manager) syncOnce(ctx context.Context, addr string) error {
	var d net.Dialer
	dctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	nc, err := d.DialContext(dctx, "tcp", addr)
	cancel()
	if err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = nc.Close() })
	defer stop()
	defer nc.Close()

	var read atomic.Int64
	r := resp.NewReader(bufio.NewReaderSize(countingReader{r: nc, n: &read}, 64*1024))
	w := resp.NewWriter(nc)
	w.Command([]byte("PSYNC"), []byte("?"), []byte("-1"))
	if err := w.Flush(); err != nil {
		return err
	}
	_ = nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	v, err := r.ReadValue()
	if err != nil {
		return err
	}
	if v.Type == resp.Error {
		return fmt.Errorf("primary refused PSYNC: %s", v.Str)
	}
	if v.Type != resp.SimpleString || !strings.HasPrefix(string(v.Str), "FULLRESYNC") {
		return fmt.Errorf("unexpected PSYNC reply %q", v.String())
	}
	base := read.Load() // stream offsets count from after the handshake
	m.syncing.Store(true)
	m.store.Flush()
	m.fullSyncs.Add(1)
	m.log.Info("full sync started", "primary", addr)

	// ACK sender.
	ackCtx, ackCancel := context.WithCancel(ctx)
	defer ackCancel()
	go func() {
		t := time.NewTicker(m.cfg.PingInterval)
		defer t.Stop()
		for {
			select {
			case <-ackCtx.Done():
				return
			case <-t.C:
				w.Command([]byte("REPLCONF"), []byte("ACK"), []byte(strconv.FormatInt(m.appliedOffset.Load(), 10)))
				_ = nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if w.Flush() != nil {
					_ = nc.Close()
					return
				}
			}
		}
	}()

	for {
		// The primary pings every PingInterval; silence means it is gone.
		_ = nc.SetReadDeadline(time.Now().Add(5*m.cfg.PingInterval + 2*time.Second))
		args, err := r.ReadCommand()
		if err != nil {
			return err
		}
		m.lastIO.Store(time.Now().UnixMilli())
		if err := m.apply(args); err != nil {
			return err
		}
		m.appliedOffset.Store(read.Load() - base - int64(r.Buffered()))
	}
}

var errBadStream = errors.New("malformed replication stream")

func (m *Manager) apply(args [][]byte) error {
	if len(args) == 0 {
		return nil
	}
	switch strings.ToUpper(string(args[0])) {
	case "SET":
		e := store.Effect{Kind: store.EffectSet}
		switch len(args) {
		case 3:
		case 5:
			at, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil {
				return errBadStream
			}
			e.ExpireAt = at
		default:
			return errBadStream
		}
		e.Key, e.Val = string(args[1]), args[2]
		m.store.Apply(e)
	case "DEL":
		if len(args) != 2 {
			return errBadStream
		}
		m.store.Apply(store.Effect{Kind: store.EffectDel, Key: string(args[1])})
	case "DCACHE.SYNCED":
		m.syncing.Store(false)
		m.linkUp.Store(true)
		m.log.Info("full sync complete", "keys", m.store.Len())
	case "PING":
	default:
		return fmt.Errorf("%w: unexpected command %q", errBadStream, args[0])
	}
	return nil
}

// ---- commands and INFO ----

func (m *Manager) cmdReplicaof(c *server.Conn, args [][]byte) {
	if m.cfg.ClusterManaged {
		c.W().Error("ERR REPLICAOF not allowed in cluster mode: roles follow cluster failover")
		return
	}
	if strings.EqualFold(string(args[1]), "no") && strings.EqualFold(string(args[2]), "one") {
		m.Follow("")
		c.W().OK()
		return
	}
	port, err := strconv.Atoi(string(args[2]))
	if err != nil || port <= 0 || port > 65535 {
		c.W().Error("ERR Invalid master port")
		return
	}
	m.Follow(net.JoinHostPort(string(args[1]), strconv.Itoa(port)))
	c.W().OK()
}

func (m *Manager) cmdRole(c *server.Conn, _ [][]byte) {
	w := c.W()
	if m.isReplica.Load() {
		addr := m.PrimaryAddr()
		h, p, _ := net.SplitHostPort(addr)
		port, _ := strconv.Atoi(p)
		state := "connect"
		if m.syncing.Load() {
			state = "sync"
		} else if m.linkUp.Load() {
			state = "connected"
		}
		w.ArrayHeader(5)
		w.BulkString("slave")
		w.BulkString(h)
		w.Int(int64(port))
		w.BulkString(state)
		w.Int(m.appliedOffset.Load())
		return
	}
	reps := m.Replicas()
	w.ArrayHeader(3)
	w.BulkString("master")
	w.Int(0)
	w.ArrayHeader(len(reps))
	for _, r := range reps {
		h, p, _ := net.SplitHostPort(r.Addr)
		w.ArrayHeader(3)
		w.BulkString(h)
		w.BulkString(p)
		w.BulkString(strconv.FormatInt(r.AckBytes, 10))
	}
}

// Info returns lines for the INFO replication section.
func (m *Manager) Info() []string {
	if m.isReplica.Load() {
		addr := m.PrimaryAddr()
		h, p, _ := net.SplitHostPort(addr)
		status := "down"
		if m.linkUp.Load() {
			status = "up"
		}
		lastIO := int64(-1)
		if t := m.lastIO.Load(); t > 0 {
			lastIO = (time.Now().UnixMilli() - t) / 1000
		}
		return []string{
			"master_host:" + h,
			"master_port:" + p,
			"master_link_status:" + status,
			"master_last_io_seconds_ago:" + strconv.FormatInt(lastIO, 10),
			"master_sync_in_progress:" + map[bool]string{true: "1", false: "0"}[m.syncing.Load()],
			"slave_repl_offset:" + strconv.FormatInt(m.appliedOffset.Load(), 10),
			"dcache_full_syncs:" + strconv.FormatUint(m.fullSyncs.Load(), 10),
		}
	}
	reps := m.Replicas()
	lines := []string{"connected_slaves:" + strconv.Itoa(len(reps)), "master_replid:" + m.replID}
	for i, r := range reps {
		h, p, _ := net.SplitHostPort(r.Addr)
		state := "wait_bgsave"
		if r.Synced {
			state = "online"
		}
		lines = append(lines, fmt.Sprintf("slave%d:ip=%s,port=%s,state=%s,offset=%d,lag=%d,sent=%d",
			i, h, p, state, r.AckBytes, r.LagMillis/1000, r.SentBytes))
	}
	return lines
}

// Stats for metrics.
type Stats struct {
	Replicas   int
	LinkUp     bool
	Following  bool
	Applied    int64
	FullSyncs  uint64
	MaxLagByte int64
}

// Stats returns replication gauges.
func (m *Manager) Stats() Stats {
	st := Stats{LinkUp: m.linkUp.Load(), Following: m.isReplica.Load(), Applied: m.appliedOffset.Load(), FullSyncs: m.fullSyncs.Load()}
	for _, r := range m.Replicas() {
		st.Replicas++
		if lag := r.SentBytes - r.AckBytes; lag > st.MaxLagByte {
			st.MaxLagByte = lag
		}
	}
	return st
}
