// Package replication streams a primary's keyspace to its replicas.
//
// The replication stream is a sequence of ordinary RESP commands (SET with
// an absolute PXAT expiry, DEL, PING), so it is easy to inspect. Every byte
// of it has an absolute offset under the primary's replication ID, and the
// most recent bytes are kept in a ring buffer, the backlog.
//
// Full sync. A replica that is new, or whose offset is no longer in the
// backlog, receives a snapshot followed by the live stream. Consistency of
// the snapshot/stream splice comes from the store's per-shard effect
// sequence numbers: the primary registers the replica's stream buffer
// first, then snapshots shard by shard, remembering each shard's sequence
// number at the moment of its copy. Buffered effects with a sequence number
// at or below that are already contained in the snapshot and are skipped;
// everything after is applied in order. Writes never pause while a snapshot
// is taken. Once the buffer has been drained past the snapshot, the primary
// sends DCACHE.SYNCED <offset>: from then on the stream is byte for byte the
// backlog, and the replica counts its offset from there.
//
// Partial resync. A replica that loses its link remembers the replication
// ID and offset it reached and sends PSYNC <replid> <offset>. If the ID
// matches and the offset is still in the backlog, the primary answers
// +CONTINUE and streams the missing bytes, so a short network blip costs
// only the writes made during it instead of a full keyspace transfer.
//
// Replicas acknowledge their offset every second (REPLCONF ACK), which the
// primary reports as replication lag. A replica that falls more than
// OutputLimit bytes behind is disconnected and resynchronises, like Redis'
// client-output-buffer-limit for replicas.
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
	BacklogSize  int           // replication backlog for partial resync (default 1 MiB, negative disables)
	PingInterval time.Duration // primary -> replica heartbeat and replica ACK period (default 1s)
	Logger       *slog.Logger
	// ClusterManaged disables REPLICAOF: in cluster mode roles follow the
	// cluster's failover decisions.
	ClusterManaged bool
}

// DefaultBacklogSize matches Redis' repl-backlog-size default.
const DefaultBacklogSize = 1 << 20

// Manager plays both sides: it serves PSYNC to replicas and, when told to
// follow a primary, runs the replica loop.
type Manager struct {
	cfg   Config
	store *store.Store
	srv   *server.Server
	log   *slog.Logger

	nReplicas atomic.Int32
	// mu guards the replication ID, the backlog and the stream set. It is
	// taken inside store shard locks (Publish), so code holding mu must
	// never call into the store.
	mu      sync.Mutex
	replID  string
	backlog *backlog
	streams map[*stream]struct{}
	// active is set once a replica has connected since the last ID change;
	// until then there is nobody to keep history for. Written under mu.
	active atomic.Bool

	followMu     sync.Mutex
	followCancel context.CancelFunc
	followDone   chan struct{}
	primaryAddr  string

	isReplica     atomic.Bool
	linkUp        atomic.Bool
	syncing       atomic.Bool
	appliedOffset atomic.Int64
	fullSyncs     atomic.Uint64
	partialSyncs  atomic.Uint64
	lastIO        atomic.Int64 // unix ms of last byte from primary

	// Replica side: where a reconnect may continue from. Guarded by
	// followMu while no follow loop runs, and owned by the loop otherwise.
	cachedID     string
	cachedOffset int64

	// Primary side counters, as in INFO stats.
	servedFull    atomic.Uint64
	servedPartial atomic.Uint64

	stopPing chan struct{}
	pingDone chan struct{}
}

// New creates a manager. Call Attach once the store and server exist; the
// store must be created with OnEffect set to the manager's Publish.
func New(cfg Config) *Manager {
	if cfg.OutputLimit <= 0 {
		cfg.OutputLimit = 64 << 20
	}
	if cfg.BacklogSize == 0 {
		cfg.BacklogSize = DefaultBacklogSize
	}
	if cfg.BacklogSize < 0 {
		cfg.BacklogSize = 0
	}
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	return &Manager{
		cfg: cfg, log: cfg.Logger, replID: newReplID(), backlog: newBacklog(cfg.BacklogSize),
		streams: map[*stream]struct{}{},
	}
}

func newReplID() string {
	id := make([]byte, 20)
	_, _ = rand.Read(id)
	return hex.EncodeToString(id)
}

// Attach wires the manager to the store and server, registers PSYNC,
// REPLCONF and REPLICAOF, and starts the heartbeat to replicas.
func (m *Manager) Attach(st *store.Store, srv *server.Server) {
	m.store, m.srv = st, srv
	srv.Register(&server.Command{Name: "psync", Arity: 3, Handler: m.cmdPsync})
	srv.Register(&server.Command{Name: "sync", Arity: 1, Handler: m.cmdPsync})
	srv.Register(&server.Command{Name: "replconf", Arity: -2, Handler: cmdReplconf})
	srv.Register(&server.Command{Name: "replicaof", Arity: 3, Handler: m.cmdReplicaof})
	srv.Register(&server.Command{Name: "slaveof", Arity: 3, Handler: m.cmdReplicaof})
	srv.Register(&server.Command{Name: "role", Arity: 1, Handler: m.cmdRole})
	m.stopPing, m.pingDone = make(chan struct{}), make(chan struct{})
	go m.pingLoop()
}

// ReplID is the current replication ID.
func (m *Manager) ReplID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.replID
}

// Offset is the primary's replication offset (bytes of stream produced
// under the current replication ID).
func (m *Manager) Offset() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.backlog.end
}

// Publish is the store's OnEffect hook. It runs under a shard lock, so it
// only appends to the backlog and to per-replica buffers.
func (m *Manager) Publish(e store.Effect) {
	if m.isReplica.Load() {
		return // a replica's effects come from its primary's stream
	}
	if !m.active.Load() {
		return
	}
	en := entry{shard: e.Shard, seq: e.Seq, data: encodeEffect(nil, e)}
	m.mu.Lock()
	if m.active.Load() {
		m.appendLocked(en)
	}
	m.mu.Unlock()
}

// appendLocked adds an encoded command to the stream: backlog first, then
// every replica buffer.
func (m *Manager) appendLocked(en entry) {
	m.backlog.write(en.data)
	en.end = m.backlog.end
	for s := range m.streams {
		s.push(en)
	}
}

var pingCmd = []byte("*1\r\n$4\r\nPING\r\n")

// pingLoop sends PING through the stream (and so the backlog, like Redis)
// so replicas can tell a quiet primary from a dead one.
func (m *Manager) pingLoop() {
	defer close(m.pingDone)
	t := time.NewTicker(m.cfg.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-m.stopPing:
			return
		case <-t.C:
			if m.nReplicas.Load() == 0 || m.isReplica.Load() {
				continue
			}
			m.mu.Lock()
			m.appendLocked(entry{shard: -1, data: pingCmd})
			m.mu.Unlock()
		}
	}
}

// encodeEffect appends the RESP command that reproduces e.
func encodeEffect(dst []byte, e store.Effect) []byte {
	switch e.Kind {
	case store.EffectSet:
		if e.ExpireAt != 0 {
			return appendCommand(dst, []byte("SET"), []byte(e.Key), e.Val, []byte("PXAT"), strconv.AppendInt(nil, e.ExpireAt, 10))
		}
		return appendCommand(dst, []byte("SET"), []byte(e.Key), e.Val)
	case store.EffectDel:
		return appendCommand(dst, []byte("DEL"), []byte(e.Key))
	}
	return dst
}

func appendCommand(dst []byte, args ...[]byte) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(len(args)), 10)
	dst = append(dst, '\r', '\n')
	for _, a := range args {
		dst = append(dst, '$')
		dst = strconv.AppendInt(dst, int64(len(a)), 10)
		dst = append(dst, '\r', '\n')
		dst = append(dst, a...)
		dst = append(dst, '\r', '\n')
	}
	return dst
}

// ---- primary side ----

// entry is one encoded command of the stream. shard and seq identify store
// effects so a full sync can skip those already in its snapshot; shard is
// -1 for anything else (PING, backlog replay).
type entry struct {
	shard int
	seq   uint64
	data  []byte // shared between replicas, never modified
	end   int64  // stream offset just after data
}

type stream struct {
	m       *Manager
	nc      net.Conn
	addr    string
	mu      sync.Mutex
	buf     []entry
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

func (s *stream) push(e entry) {
	s.mu.Lock()
	if !s.over {
		s.bytes += int64(len(e.data))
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

func (s *stream) take() ([]entry, bool) {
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

func (m *Manager) cmdPsync(c *server.Conn, args [][]byte) {
	if m.srv.ReadOnly() {
		c.W().Error("ERR this node is a replica: chained replication is not supported")
		return
	}
	wantID, wantOff := "?", int64(-1)
	if len(args) == 3 {
		wantID = string(args[1])
		if n, err := strconv.ParseInt(string(args[2]), 10, 64); err == nil {
			wantOff = n
		}
	}
	nc, r, w := c.Hijack()
	s := &stream{m: m, nc: nc, addr: nc.RemoteAddr().String(), notify: make(chan struct{}, 1), closed: make(chan struct{})}
	s.ackTime.Store(time.Now().UnixMilli())

	// Decide and register atomically with respect to Publish, so the
	// stream continues exactly where the backlog copy (or the snapshot
	// registration point) ends.
	m.mu.Lock()
	m.active.Store(true)
	replID := m.replID
	missing, partial := []byte(nil), false
	if wantID == replID {
		missing, partial = m.backlog.since(wantOff)
	}
	regOffset := m.backlog.end
	m.streams[s] = struct{}{}
	if partial && len(missing) > 0 {
		s.push(entry{shard: -1, data: missing, end: regOffset})
	}
	m.mu.Unlock()
	m.nReplicas.Add(1)

	if partial {
		w.SimpleString("CONTINUE " + replID)
	} else {
		w.SimpleString(fmt.Sprintf("FULLRESYNC %s %d", replID, regOffset))
	}
	if err := w.Flush(); err != nil {
		m.dropStream(s)
		return
	}
	go m.readAcks(s, r)
	if partial {
		m.servedPartial.Add(1)
		s.synced.Store(true)
		m.log.Info("replica continuing from backlog", "replica", s.addr, "offset", wantOff, "bytes", len(missing))
		go m.feed(s, nil)
		return
	}
	m.servedFull.Add(1)
	m.log.Info("replica connected, starting full sync", "replica", s.addr)
	go m.fullSync(s, regOffset)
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

// fullSync sends a snapshot, splices the buffered live stream onto it and
// then hands over to feed. regOffset is the stream offset at which s was
// registered: everything before it is covered by the snapshot.
func (m *Manager) fullSync(s *stream, regOffset int64) {
	w := resp.NewWriter(countingWriter{w: s.nc, n: &s.sent})
	seqs := make([]uint64, m.store.ShardCount())
	var scratch []byte
	for i := range seqs {
		items, seq := m.store.SnapshotShard(i)
		seqs[i] = seq
		for _, it := range items {
			scratch = encodeEffect(scratch[:0], store.Effect{Kind: store.EffectSet, Key: it.Key, Val: it.Val, ExpireAt: it.ExpireAt})
			w.Raw(scratch)
		}
		if w.Err() != nil {
			m.dropStream(s)
			return
		}
	}
	// Everything pushed after this take() was produced after every shard
	// was copied, so only this batch needs filtering.
	batch, over := s.take()
	if over {
		m.log.Warn("replica too far behind during full sync, disconnecting", "replica", s.addr)
		m.dropStream(s)
		return
	}
	pos := regOffset
	for _, e := range batch {
		if e.shard < 0 || e.seq > seqs[e.shard] {
			w.Raw(e.data)
		}
		pos = e.end
	}
	w.Command([]byte("DCACHE.SYNCED"), strconv.AppendInt(nil, pos, 10))
	if w.Flush() != nil {
		m.dropStream(s)
		return
	}
	s.synced.Store(true)
	m.log.Info("replica full sync sent", "replica", s.addr, "bytes", s.sent.Load(), "offset", pos)
	m.feed(s, w)
}

// feed copies the live stream to the replica until it disconnects.
func (m *Manager) feed(s *stream, w *resp.Writer) {
	defer m.dropStream(s)
	if w == nil {
		w = resp.NewWriter(countingWriter{w: s.nc, n: &s.sent})
	}
	for {
		select {
		case <-s.closed:
			return
		case <-s.notify:
		}
		batch, over := s.take()
		if over {
			m.log.Warn("replica too far behind, disconnecting", "replica", s.addr, "limit", m.cfg.OutputLimit)
			return
		}
		for _, e := range batch {
			w.Raw(e.data)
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
	AckOffset int64 // last stream offset the replica acknowledged
	LagMillis int64 // time since the last acknowledgement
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
			AckOffset: s.acked.Load(), LagMillis: now - s.ackTime.Load(),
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
	wasReplica := m.isReplica.Swap(replica)
	m.linkUp.Store(false)
	if !replica {
		if wasReplica {
			// Our data now diverges from the old primary's history: start
			// a new history so no replica continues from a stale offset.
			m.mu.Lock()
			m.replID = newReplID()
			m.backlog.reset()
			m.active.Store(false)
			m.mu.Unlock()
			m.cachedID, m.cachedOffset = "", 0
		}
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

// Close stops following, disconnects replicas and stops the heartbeat.
func (m *Manager) Close() {
	m.followMu.Lock()
	if m.followCancel != nil {
		m.followCancel()
		<-m.followDone
		m.followCancel = nil
	}
	m.followMu.Unlock()
	if m.stopPing != nil {
		select {
		case <-m.stopPing:
		default:
			close(m.stopPing)
			<-m.pingDone
		}
	}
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

// syncOnce runs one replication session: handshake, then apply commands
// until the link fails. On return m.cachedID/cachedOffset say where the
// next session can continue from ("" when only a full sync will do).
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
	wantID, wantOff := "?", int64(-1)
	if m.cachedID != "" {
		wantID, wantOff = m.cachedID, m.cachedOffset
	}
	w.Command([]byte("PSYNC"), []byte(wantID), strconv.AppendInt(nil, wantOff, 10))
	if err := w.Flush(); err != nil {
		return err
	}
	_ = nc.SetReadDeadline(time.Now().Add(10 * time.Second))
	v, err := r.ReadValue()
	if err != nil {
		return err
	}
	replID, partial, err := parsePsyncReply(v)
	if err != nil {
		return err
	}
	// consumed counts connection bytes the reader has handed out; once in
	// sync, consumed()-base is the stream offset applied.
	consumed := func() int64 { return read.Load() - int64(r.Buffered()) }
	var base int64
	inSync := false
	if partial {
		base = consumed() - wantOff
		inSync = true
		m.partialSyncs.Add(1)
		m.linkUp.Store(true)
		m.log.Info("partial resync", "primary", addr, "offset", wantOff)
	} else {
		m.cachedID = "" // our keyspace is about to be replaced
		m.syncing.Store(true)
		m.appliedOffset.Store(0)
		m.store.Flush()
		m.fullSyncs.Add(1)
		m.log.Info("full sync started", "primary", addr)
	}
	defer func() {
		if inSync {
			m.cachedID, m.cachedOffset = replID, m.appliedOffset.Load()
		}
	}()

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
				w.Command([]byte("REPLCONF"), []byte("ACK"), strconv.AppendInt(nil, m.appliedOffset.Load(), 10))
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
		syncedAt, err := m.apply(args, inSync)
		if err != nil {
			return err
		}
		if syncedAt >= 0 {
			base = consumed() - syncedAt
			inSync = true
		}
		if inSync {
			m.appliedOffset.Store(consumed() - base)
		}
	}
}

func parsePsyncReply(v resp.Value) (replID string, partial bool, err error) {
	if v.Type == resp.Error {
		return "", false, fmt.Errorf("primary refused PSYNC: %s", v.Str)
	}
	if v.Type != resp.SimpleString {
		return "", false, fmt.Errorf("unexpected PSYNC reply %q", v.String())
	}
	f := strings.Fields(string(v.Str))
	switch {
	case len(f) == 2 && f[0] == "CONTINUE":
		return f[1], true, nil
	case len(f) == 3 && f[0] == "FULLRESYNC":
		return f[1], false, nil
	}
	return "", false, fmt.Errorf("unexpected PSYNC reply %q", v.Str)
}

var errBadStream = errors.New("malformed replication stream")

// apply executes one stream command. It returns the offset announced by
// DCACHE.SYNCED, or -1 for any other command.
func (m *Manager) apply(args [][]byte, inSync bool) (int64, error) {
	if len(args) == 0 {
		return -1, nil
	}
	switch strings.ToUpper(string(args[0])) {
	case "SET":
		e := store.Effect{Kind: store.EffectSet}
		switch len(args) {
		case 3:
		case 5:
			if !strings.EqualFold(string(args[3]), "PXAT") {
				return -1, errBadStream
			}
			at, err := strconv.ParseInt(string(args[4]), 10, 64)
			if err != nil {
				return -1, errBadStream
			}
			e.ExpireAt = at
		default:
			return -1, errBadStream
		}
		e.Key, e.Val = string(args[1]), args[2]
		m.store.Apply(e)
	case "DEL":
		if len(args) != 2 {
			return -1, errBadStream
		}
		m.store.Apply(store.Effect{Kind: store.EffectDel, Key: string(args[1])})
	case "DCACHE.SYNCED":
		if inSync || len(args) != 2 {
			return -1, errBadStream
		}
		off, err := strconv.ParseInt(string(args[1]), 10, 64)
		if err != nil || off < 0 {
			return -1, errBadStream
		}
		m.syncing.Store(false)
		m.linkUp.Store(true)
		m.log.Info("full sync complete", "keys", m.store.Len(), "offset", off)
		return off, nil
	case "PING":
	default:
		return -1, fmt.Errorf("%w: unexpected command %q", errBadStream, args[0])
	}
	return -1, nil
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
	w.Int(m.Offset())
	w.ArrayHeader(len(reps))
	for _, r := range reps {
		h, p, _ := net.SplitHostPort(r.Addr)
		w.ArrayHeader(3)
		w.BulkString(h)
		w.BulkString(p)
		w.BulkString(strconv.FormatInt(r.AckOffset, 10))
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
			"master_sync_in_progress:" + boolDigit(m.syncing.Load()),
			"slave_repl_offset:" + strconv.FormatInt(m.appliedOffset.Load(), 10),
			"dcache_full_syncs:" + strconv.FormatUint(m.fullSyncs.Load(), 10),
			"dcache_partial_syncs:" + strconv.FormatUint(m.partialSyncs.Load(), 10),
		}
	}
	reps := m.Replicas()
	m.mu.Lock()
	replID, off, start, hist := m.replID, m.backlog.end, m.backlog.start(), m.backlog.n
	m.mu.Unlock()
	lines := []string{"connected_slaves:" + strconv.Itoa(len(reps))}
	for i, r := range reps {
		h, p, _ := net.SplitHostPort(r.Addr)
		state := "wait_bgsave"
		if r.Synced {
			state = "online"
		}
		lines = append(lines, fmt.Sprintf("slave%d:ip=%s,port=%s,state=%s,offset=%d,lag=%d,sent=%d",
			i, h, p, state, r.AckOffset, r.LagMillis/1000, r.SentBytes))
	}
	return append(lines,
		"master_replid:"+replID,
		"master_repl_offset:"+strconv.FormatInt(off, 10),
		"repl_backlog_size:"+strconv.Itoa(m.cfg.BacklogSize),
		"repl_backlog_first_byte_offset:"+strconv.FormatInt(start, 10),
		"repl_backlog_histlen:"+strconv.Itoa(hist),
		"sync_full:"+strconv.FormatUint(m.servedFull.Load(), 10),
		"sync_partial_ok:"+strconv.FormatUint(m.servedPartial.Load(), 10),
	)
}

func boolDigit(b bool) string {
	if b {
		return "1"
	}
	return "0"
}

// Stats for metrics.
type Stats struct {
	Replicas      int
	LinkUp        bool
	Following     bool
	Applied       int64
	Offset        int64 // primary: stream offset produced
	FullSyncs     uint64
	PartialSyncs  uint64
	ServedFull    uint64
	ServedPartial uint64
	MaxLagByte    int64
}

// Stats returns replication gauges.
func (m *Manager) Stats() Stats {
	st := Stats{
		LinkUp: m.linkUp.Load(), Following: m.isReplica.Load(), Applied: m.appliedOffset.Load(),
		FullSyncs: m.fullSyncs.Load(), PartialSyncs: m.partialSyncs.Load(),
		ServedFull: m.servedFull.Load(), ServedPartial: m.servedPartial.Load(),
	}
	if !st.Following {
		st.Offset = m.Offset()
	}
	for _, r := range m.Replicas() {
		st.Replicas++
		if !r.Synced {
			continue
		}
		if lag := st.Offset - r.AckOffset; lag > st.MaxLagByte {
			st.MaxLagByte = lag
		}
	}
	return st
}
