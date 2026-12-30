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
// Failover. A replica in sync adopts its primary's replication ID and writes
// the stream it applies into its own backlog, so its history is a byte for
// byte prefix of the primary's. On promotion it starts a new ID but keeps
// the old one as a secondary ID, valid up to the offset it had reached. The
// other replicas of the failed primary then continue with PSYNC <old id>
// <offset> and receive only what they miss; +CONTINUE <new id> tells them
// which history they follow from now on. A replica that got further than the
// promoted one holds writes that history lacks and needs a full sync.
//
// Replicas acknowledge their offset every second and after every PING (REPLCONF
// ACK). The primary reports it as replication lag, and WAIT (see wait.go) uses it
// to tell a client that its writes have arrived. A replica that falls more than
// OutputLimit bytes behind is disconnected and resynchronises, like Redis'
// client-output-buffer-limit for replicas.
package replication

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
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

// Term is the time during which a node was the primary of its shard. The zero
// value means that nobody has said so, as outside of a cluster.
type Term struct {
	Primary string // ID of the node
	Epoch   uint64
}

// replaces reports whether a replica with data from old may give it up for that
// of the primary of t. It must not if the epoch is lower, or if it is the same
// node in the same epoch: a primary with another history all of a sudden was
// restarted and has lost its data.
func (t Term) replaces(old Term) bool {
	if t == (Term{}) || old == (Term{}) {
		return true
	}
	return t.Epoch > old.Epoch || t.Epoch == old.Epoch && t.Primary != old.Primary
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
	// replID2 is the history this node followed before it was promoted, "" if
	// none. Offsets up to secondOffset mean the same bytes under both IDs.
	replID2      string
	secondOffset int64
	// inHistory says, on a replica, that the keyspace is exactly the state at
	// offset backlog.end of history replID. Without it only a full sync will
	// do. Only the follow loop and setRole write it.
	inHistory bool
	// historyTerm says, while inHistory is set, whose history that is.
	historyTerm Term
	// active is set once a replica has connected since the last ID change;
	// until then there is nobody to keep history for. Written under mu.
	active atomic.Bool
	// writeEnd is the offset after the last write in the stream, pingEnd the
	// one after the last PING. Both are guarded by mu.
	writeEnd, pingEnd int64
	waiters           map[*waiter]struct{} // guarded by mu
	nWaiters          atomic.Int32
	// quiet stops heartbeats while this primary hands its shard over.
	quiet atomic.Bool
	// refusing is set for good once this primary gives its keys away.
	refusing atomic.Bool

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
		streams: map[*stream]struct{}{}, waiters: map[*waiter]struct{}{},
	}
}

// newReplID makes an ID of 40 hexadecimal digits, as in Redis. It is random after
// the time in the first 16, so that of two histories that one primary has begun in
// the same epoch, the cluster can tell which one was first: the one before a
// restart, which made the primary begin with nothing.
func newReplID() string {
	id := make([]byte, 20)
	binary.BigEndian.PutUint64(id, uint64(time.Now().UnixNano()))
	_, _ = rand.Read(id[8:])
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
	srv.Register(&server.Command{Name: "wait", Arity: 3, Handler: m.cmdWait})
	srv.Register(&server.Command{Name: "role", Arity: 1, Handler: m.cmdRole})
	m.stopPing, m.pingDone = make(chan struct{}), make(chan struct{})
	go m.pingLoop()
}

// ReplID is the current replication ID. A replica in sync reports the ID of
// the primary it follows.
func (m *Manager) ReplID() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.replID
}

// Position is the history this node's keyspace belongs to and how far into
// it the node is. A replica that never completed a sync has none ("", 0).
// Offsets are only comparable between nodes that report the same ID.
func (m *Manager) Position() (id string, offset int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.isReplica.Load() && !m.inHistory {
		return "", 0
	}
	return m.replID, m.backlog.end
}

// Progress is Position together with the primary that a replica's data is from.
func (m *Manager) Progress() (id string, offset int64, from Term) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.isReplica.Load() {
		return m.replID, m.backlog.end, Term{}
	}
	if !m.inHistory {
		return "", 0, Term{}
	}
	return m.replID, m.backlog.end, m.historyTerm
}

// Quiesce stops the heartbeats of a primary that is about to hand its shard
// to a replica. Heartbeats advance the replication offset, so one sent during
// the handover could put a replica ahead of the one being promoted and cost
// it a full sync. Changing role starts them again.
func (m *Manager) Quiesce() { m.quiet.Store(true) }

// Refuse disconnects all replicas and accepts no more. A primary calls it before it
// gives its keys to other shards and leaves: a replica that follows such a move only
// for a part of the way would take what is left for the whole keyspace.
func (m *Manager) Refuse() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.refusing.Store(true)
	for s := range m.streams {
		s.close()
	}
}

// Offset is the replication offset (bytes of stream produced, or applied on
// a replica, under the current replication ID).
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
		m.writeEnd = m.backlog.end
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
			if m.nReplicas.Load() == 0 || m.isReplica.Load() || m.quiet.Load() {
				continue
			}
			m.mu.Lock()
			if m.active.Load() { // not demoted in the meantime
				m.pingLocked()
			}
			m.mu.Unlock()
		}
	}
}

// pingLocked sends a PING, which replicas acknowledge at once.
func (m *Manager) pingLocked() {
	m.appendLocked(entry{shard: -1, data: pingCmd})
	m.pingEnd = m.backlog.end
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
			// Disconnect right here: the sender may be blocked writing to
			// this very replica and would notice only at its deadline.
			s.over = true
			s.buf = nil
			s.close()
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
	if m.refusing.Load() {
		c.W().Error("ERR this node is leaving")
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
	afterFailover := m.replID2 != "" && wantID == m.replID2 && wantOff <= m.secondOffset
	if wantID == replID || afterFailover {
		missing, partial = m.backlog.since(wantOff)
	}
	regOffset := m.backlog.end
	m.streams[s] = struct{}{}
	if m.refusing.Load() { // since the check above
		s.close()
	}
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
		m.log.Info("replica continuing from backlog", "replica", s.addr, "offset", wantOff, "bytes", len(missing), "after_failover", afterFailover)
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
				m.wakeWaiters()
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
		case <-s.notify:
		}
		batch, over := s.take()
		if over {
			m.log.Warn("replica too far behind, disconnecting", "replica", s.addr, "limit", m.cfg.OutputLimit)
			return
		}
		select {
		case <-s.closed:
			return
		default:
		}
		for _, e := range batch {
			w.Raw(e.data)
		}
		_ = s.nc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if err := w.Flush(); err != nil {
			if _, over := s.take(); over {
				m.log.Warn("replica too far behind, disconnecting", "replica", s.addr, "limit", m.cfg.OutputLimit)
			}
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
	m.setRole(addr != "", addr, Term{})
}

// BecomeReplica makes the node a read-only replica. addr may be empty while
// the cluster has no primary for the shard yet: the node then stays
// read-only without following anyone.
func (m *Manager) BecomeReplica(addr string) { m.setRole(true, addr, Term{}) }

// BecomeReplicaOf is BecomeReplica for a cluster that tells primaries apart. The
// node then keeps the data it has from one term if the primary of an older one,
// or the same one after a restart, offers to replace it.
func (m *Manager) BecomeReplicaOf(addr string, term Term) { m.setRole(true, addr, term) }

// BecomePrimary stops following and makes the node writable.
func (m *Manager) BecomePrimary() { m.setRole(false, "", Term{}) }

func (m *Manager) setRole(replica bool, addr string, term Term) {
	m.followMu.Lock()
	defer m.followMu.Unlock()
	if m.followCancel != nil {
		m.followCancel()
		<-m.followDone
		m.followCancel = nil
	}
	m.primaryAddr = addr
	wasReplica := m.isReplica.Load()
	m.linkUp.Store(false)
	if wasReplica != replica {
		m.quiet.Store(false)
	}
	if !replica {
		if wasReplica {
			m.startOwnHistory()
			m.isReplica.Store(false)
		}
		m.srv.SetReadOnly(false)
		m.store.SetIgnoreMaxMemory(false)
		m.log.Info("node is a primary")
		return
	}
	m.isReplica.Store(true)
	m.srv.SetReadOnly(true)
	m.store.SetIgnoreMaxMemory(true)
	m.mu.Lock()
	if !wasReplica {
		// Our own writes may be missing from the new primary, and one still
		// in flight here would go unrecorded, so start with a full sync.
		m.inHistory = false
		m.replID2, m.secondOffset = "", 0
		m.active.Store(false)
	}
	m.failWaitersLocked()
	// Drop our own replicas: chained replication is not supported.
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
		m.followLoop(ctx, addr, term)
	}()
}

// startOwnHistory gives a replica being promoted a new replication ID: its
// data diverges from the old primary's from here on. If it was in sync, the
// offset and backlog carry on, and the old ID stays valid up to this offset so
// the other replicas can continue from us. The follow loop must have stopped.
func (m *Manager) startOwnHistory() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.inHistory {
		m.replID2, m.secondOffset = m.replID, m.backlog.end
		// Record writes from the very first one: siblings reconnect later.
		m.active.Store(true)
	} else {
		m.replID2, m.secondOffset = "", 0
		m.backlog.resetTo(0)
		m.active.Store(false)
	}
	m.replID = newReplID()
	m.inHistory = false
	m.writeEnd, m.pingEnd = m.backlog.end, 0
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

func (m *Manager) followLoop(ctx context.Context, addr string, term Term) {
	const first = 100 * time.Millisecond
	backoff := first
	for {
		err := m.syncOnce(ctx, addr, term)
		if m.linkUp.Load() {
			backoff = first // it was in sync, so this is new trouble
		}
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
// until the link fails. While in sync, m.replID and the backlog follow the
// primary's, so the next session can continue where this one stopped.
func (m *Manager) syncOnce(ctx context.Context, addr string, term Term) error {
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
	m.mu.Lock()
	if m.inHistory {
		wantID, wantOff = m.replID, m.backlog.end
	}
	m.mu.Unlock()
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
		if wantID == "?" {
			return errors.New("primary continued a history this replica does not have")
		}
		base = consumed() - wantOff
		inSync = true
		// After a failover the same history goes on under a new ID.
		m.mu.Lock()
		m.replID, m.historyTerm = replID, term
		m.mu.Unlock()
		m.partialSyncs.Add(1)
		m.linkUp.Store(true)
		m.log.Info("partial resync", "primary", addr, "offset", wantOff)
	} else {
		m.mu.Lock()
		if m.inHistory && replID != m.replID && !term.replaces(m.historyTerm) {
			from := m.historyTerm
			m.mu.Unlock()
			return fmt.Errorf("%w: it is from %s in epoch %d", errKeepData, from.Primary, from.Epoch)
		}
		m.inHistory = false // our keyspace is about to be replaced
		m.mu.Unlock()
		m.syncing.Store(true)
		m.appliedOffset.Store(0)
		m.store.Flush()
		m.fullSyncs.Add(1)
		m.log.Info("full sync started", "primary", addr)
	}

	// ACK sender. ackNow asks for one ahead of time: a client of the primary
	// may be blocked in WAIT.
	ackNow := make(chan struct{}, 1)
	requestAck := func() {
		select {
		case ackNow <- struct{}{}:
		default:
		}
	}
	if inSync {
		requestAck()
	}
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
			case <-ackNow:
			}
			w.Command([]byte("REPLCONF"), []byte("ACK"), strconv.AppendInt(nil, m.appliedOffset.Load(), 10))
			_ = nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if w.Flush() != nil {
				_ = nc.Close()
				return
			}
		}
	}()

	var scratch []byte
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
		switch {
		case syncedAt >= 0:
			base = consumed() - syncedAt
			inSync = true
			m.mu.Lock()
			m.replID, m.historyTerm = replID, term
			m.backlog.resetTo(syncedAt)
			m.inHistory = true
			m.mu.Unlock()
			m.appliedOffset.Store(syncedAt)
			requestAck()
		case inSync:
			// Commands are encoded canonically, so encoding the arguments
			// again yields the primary's bytes.
			scratch = appendCommand(scratch[:0], args...)
			if err := m.recordApplied(scratch, consumed()-base); err != nil {
				return err
			}
			if len(args) == 1 { // PING
				requestAck()
			}
			if cap(scratch) > maxScratch {
				scratch = nil
			}
		}
	}
}

// maxScratch bounds the encoding buffer kept between commands.
const maxScratch = 1 << 20

// recordApplied adds a command the replica has applied to its own backlog,
// which must then end at want, the offset counted on the wire.
func (m *Manager) recordApplied(data []byte, want int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.backlog.write(data)
	if m.backlog.end != want {
		m.inHistory = false
		return fmt.Errorf("%w: at offset %d after re-encoding, %d on the wire", errBadStream, m.backlog.end, want)
	}
	m.appliedOffset.Store(want)
	return nil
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

// errKeepData means that the primary has less than this replica, which should
// rather take over from it.
var errKeepData = errors.New("the primary has lost its data, keeping ours")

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
	m.mu.Lock()
	replID, off, start, hist := m.replID, m.backlog.end, m.backlog.start(), m.backlog.n
	replID2, second := m.replID2, m.secondOffset
	m.mu.Unlock()
	if replID2 == "" {
		replID2, second = strings.Repeat("0", 40), -1 // as Redis prints "none"
	}
	history := []string{
		"master_replid:" + replID,
		"master_replid2:" + replID2,
		"master_repl_offset:" + strconv.FormatInt(off, 10),
		"second_repl_offset:" + strconv.FormatInt(second, 10),
		"repl_backlog_size:" + strconv.Itoa(m.cfg.BacklogSize),
		"repl_backlog_first_byte_offset:" + strconv.FormatInt(start, 10),
		"repl_backlog_histlen:" + strconv.Itoa(hist),
	}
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
		return append([]string{
			"master_host:" + h,
			"master_port:" + p,
			"master_link_status:" + status,
			"master_last_io_seconds_ago:" + strconv.FormatInt(lastIO, 10),
			"master_sync_in_progress:" + boolDigit(m.syncing.Load()),
			"slave_repl_offset:" + strconv.FormatInt(m.appliedOffset.Load(), 10),
			"dcache_full_syncs:" + strconv.FormatUint(m.fullSyncs.Load(), 10),
			"dcache_partial_syncs:" + strconv.FormatUint(m.partialSyncs.Load(), 10),
		}, history...)
	}
	reps := m.Replicas()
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
	lines = append(lines, history...)
	return append(lines,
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
