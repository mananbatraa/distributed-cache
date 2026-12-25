package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/peer"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Config configures a cluster node.
type Config struct {
	Self              Member        // ID, Addr (advertised host:port), Shard, Role
	Seeds             []string      // addresses to contact at start-up
	VNodes            int           // virtual nodes per shard on the ring
	GossipInterval    time.Duration // default 500ms
	Fanout            int           // peers contacted per round, default 2
	FailTimeout       time.Duration // heartbeat silence before a member is dead, default 3s
	FailoverDelay     time.Duration // extra wait before a replica promotes itself, default 1s
	RebalanceInterval time.Duration // periodic safety-net rebalance, default 10s
	MigrateBatch      int           // keys per migration pipeline, default 256
	Logger            *slog.Logger
	// OnRole is called whenever this node's role or its shard's primary
	// changes (replication follows it). primary is the zero Member if this
	// node is the primary or there is none. Calls do not overlap.
	OnRole func(role Role, primary Member)
	// ReplPosition reports this node's place in the replication stream. It is
	// gossiped so the most up-to-date replica wins a failover. Optional.
	ReplPosition func() Position
	// OnHandover is called when this node, a primary with replicas, is about
	// to leave and hand its shard to one of them. Optional.
	OnHandover func()
	// OnEvacuate is called when this node, a primary that no replica can replace,
	// is about to leave and to give its keys to other shards. Optional.
	OnEvacuate func()
	// OnView is called after every layout change (metrics).
	OnView func(*View)
}

// Position is a node's place in a replication stream.
type Position struct {
	ReplID string
	Offset int64
	// Primary and Epoch say, for a replica, from whom it has its data.
	Primary string
	Epoch   uint64
}

// Stats are cumulative cluster counters.
type Stats struct {
	GossipRounds  uint64
	GossipErrors  uint64
	KeysMigrated  uint64
	MigrateErrors uint64
	ViewChanges   uint64
	Failovers     uint64
	RebalanceRuns uint64
}

// Cluster runs membership, routing and rebalancing for one node.
type Cluster struct {
	cfg     Config
	members *Membership
	view    atomic.Pointer[View]
	peers   *peer.Client
	srv     *server.Server
	store   *store.Store
	log     *slog.Logger

	kick          chan struct{}
	refreshMu     sync.Mutex   // one refresh at a time, so that the latest view wins
	roleMu        sync.RWMutex // held for writing while the role changes
	failoverMu    sync.Mutex   // held while this node decides about its role
	mu            sync.Mutex
	lastRole      Role
	lastPrimary   Member // only ID, Addr and Epoch
	sawPrimary    bool
	missingSince  time.Time
	gossipRounds  atomic.Uint64
	gossipErrors  atomic.Uint64
	migrated      atomic.Uint64
	migrateErrors atomic.Uint64
	viewChanges   atomic.Uint64
	failovers     atomic.Uint64
	rebalances    atomic.Uint64
	joined        atomic.Bool // has gossiped once, or tried to
	leaving       atomic.Bool
}

// New creates a cluster node and registers its commands and router on srv.
func New(cfg Config, srv *server.Server, st *store.Store) (*Cluster, error) {
	if cfg.Self.ID == "" || cfg.Self.Addr == "" {
		return nil, errors.New("cluster: node ID and advertised address are required")
	}
	if cfg.Self.Shard == "" {
		cfg.Self.Shard = cfg.Self.ID
	}
	if cfg.Self.Role == "" {
		cfg.Self.Role = Primary
	}
	if cfg.Self.Role != Primary && cfg.Self.Role != Replica {
		return nil, fmt.Errorf("cluster: unknown role %q", cfg.Self.Role)
	}
	if cfg.GossipInterval <= 0 {
		cfg.GossipInterval = 500 * time.Millisecond
	}
	if cfg.Fanout <= 0 {
		cfg.Fanout = 2
	}
	if cfg.FailTimeout <= 0 {
		cfg.FailTimeout = 3 * time.Second
	}
	if cfg.FailoverDelay <= 0 {
		cfg.FailoverDelay = time.Second
	}
	if cfg.RebalanceInterval <= 0 {
		cfg.RebalanceInterval = 10 * time.Second
	}
	if cfg.MigrateBatch <= 0 {
		cfg.MigrateBatch = 256
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	cfg.Self.Heartbeat = 1
	cfg.Self.Joining = cfg.Self.Role == Replica
	if cfg.Self.Incarnation == 0 {
		cfg.Self.Incarnation = time.Now().UnixNano()
	}
	c := &Cluster{
		cfg:     cfg,
		members: NewMembership(cfg.Self, cfg.FailTimeout, nil),
		peers:   peer.NewClient(),
		srv:     srv,
		store:   st,
		log:     cfg.Logger,
		kick:    make(chan struct{}, 1),
	}
	c.view.Store(c.members.View(cfg.VNodes))
	c.registerCommands()
	srv.SetRouter(c)
	return c, nil
}

// View returns the current layout.
func (c *Cluster) View() *View { return c.view.Load() }

// Members lists known members with liveness.
func (c *Cluster) Members() []MemberInfo { return c.members.Members() }

// Stats returns cumulative counters.
func (c *Cluster) Stats() Stats {
	return Stats{
		GossipRounds:  c.gossipRounds.Load(),
		GossipErrors:  c.gossipErrors.Load(),
		KeysMigrated:  c.migrated.Load(),
		MigrateErrors: c.migrateErrors.Load(),
		ViewChanges:   c.viewChanges.Load(),
		Failovers:     c.failovers.Load(),
		RebalanceRuns: c.rebalances.Load(),
	}
}

// Locate implements server.Router.
func (c *Cluster) Locate(key []byte, write, replicaOK bool) (string, bool) {
	v := c.view.Load()
	shard := v.Ring.Owner(key)
	p, ok := v.Primaries[shard]
	if !ok {
		return "", false
	}
	if p.ID == v.Self.ID && !c.leaving.Load() {
		// A primary that was restarted may learn from the others that it has lost
		// its data and has to step down. What it accepted before would be lost.
		return "", c.joined.Load()
	}
	if !write && replicaOK && v.Self.Shard == shard && v.Self.Role == Replica {
		return "", true
	}
	return p.Addr, false
}

// Run gossips, detects failures and rebalances until ctx is done.
func (c *Cluster) Run(ctx context.Context) {
	c.refresh()
	go c.rebalanceLoop(ctx)
	c.gossipRound(ctx) // join quickly
	c.checkFailover(ctx)
	c.joined.Store(true)
	t := time.NewTicker(c.cfg.GossipInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.members.Tick()
			// Also without a change here: a replica that has completed its first
			// sync can keep its shard on the ring.
			c.refresh()
			c.gossipRound(ctx)
			c.checkFailover(ctx)
		}
	}
}

// Meet adds addr as a gossip target (CLUSTER MEET).
func (c *Cluster) Meet(ctx context.Context, addr string) error {
	return c.gossipWith(ctx, addr)
}

func (c *Cluster) gossipRound(ctx context.Context) {
	c.gossipRounds.Add(1)
	v := c.view.Load()
	var targets []string
	for _, m := range v.Alive {
		if m.ID != v.Self.ID {
			targets = append(targets, m.Addr)
		}
	}
	rand.Shuffle(len(targets), func(i, j int) { targets[i], targets[j] = targets[j], targets[i] })
	if len(targets) > c.cfg.Fanout {
		targets = targets[:c.cfg.Fanout]
	}
	// Seeds bootstrap a lonely node, and are revisited now and then so a
	// partitioned cluster heals.
	if len(targets) == 0 || c.gossipRounds.Load()%10 == 0 {
		for _, s := range c.cfg.Seeds {
			if s != v.Self.Addr && !slices.Contains(targets, s) {
				targets = append(targets, s)
			}
		}
	}
	var wg sync.WaitGroup
	for _, addr := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.gossipWith(ctx, addr); err != nil {
				c.gossipErrors.Add(1)
				c.log.Debug("gossip failed", "peer", addr, "err", err)
			}
		}()
	}
	wg.Wait()
}

// digest is what we gossip: the member table with our current replication
// position.
func (c *Cluster) digest() []Member {
	if c.cfg.ReplPosition != nil {
		p := c.cfg.ReplPosition()
		c.mu.Lock()
		joining := !c.sawPrimary
		c.mu.Unlock()
		c.members.UpdateSelf(func(m *Member) {
			m.ReplID, m.ReplOffset = p.ReplID, p.Offset
			m.ReplFrom, m.ReplEpoch = p.Primary, p.Epoch
			m.Joining = m.Role == Replica && joining
		})
	}
	return c.members.Digest()
}

func (c *Cluster) gossipWith(ctx context.Context, addr string) error {
	payload, err := json.Marshal(c.digest())
	if err != nil {
		return err
	}
	// Generous timeout: a slow exchange only delays this round, while a
	// tight one would turn CPU hiccups into false failure suspicions.
	ctx, cancel := context.WithTimeout(ctx, max(c.cfg.GossipInterval*2, time.Second))
	defer cancel()
	v, err := c.peers.Do(ctx, addr, []byte("DCACHE.GOSSIP"), payload)
	if err != nil {
		return err
	}
	var theirs []Member
	if err := json.Unmarshal(v.Str, &theirs); err != nil {
		return fmt.Errorf("bad gossip reply: %w", err)
	}
	if c.members.Merge(theirs) {
		c.refresh()
	}
	return nil
}

// refresh recomputes the view and reacts to changes.
func (c *Cluster) refresh() {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	nv := c.members.View(c.cfg.VNodes)
	old := c.view.Swap(nv)
	if _, ok := nv.Primaries[nv.Self.Shard]; ok {
		// Not only once per round: a replica can copy everything from a primary
		// that is gone before the next one, and must be able to replace it.
		c.mu.Lock()
		c.sawPrimary = true
		c.mu.Unlock()
	}
	if old != nil && viewsEqual(old, nv) {
		return
	}
	c.viewChanges.Add(1)
	c.log.Info("cluster view changed", "shards", nv.Ring.Nodes(), "alive", len(nv.Alive))
	if c.cfg.OnView != nil {
		c.cfg.OnView(nv)
	}
	c.notifyRole(nv)
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func viewsEqual(a, b *View) bool {
	if !a.Ring.Equal(b.Ring) || len(a.Alive) != len(b.Alive) || a.Self.Role != b.Self.Role {
		return false
	}
	for i := range a.Alive {
		x, y := a.Alive[i], b.Alive[i]
		if x.ID != y.ID || x.Addr != y.Addr || x.Role != y.Role || x.Epoch != y.Epoch || x.Shard != y.Shard {
			return false
		}
	}
	for s, p := range a.Primaries {
		if b.Primaries[s].ID != p.ID {
			return false
		}
	}
	return true
}

func (c *Cluster) notifyRole(v *View) {
	role := v.Self.Role
	var primary Member
	if p, ok := v.Primaries[v.Self.Shard]; ok && p.ID != v.Self.ID {
		primary = Member{ID: p.ID, Addr: p.Addr, Epoch: p.Epoch}
	}
	c.mu.Lock()
	changed := role != c.lastRole || primary != c.lastPrimary
	c.lastRole, c.lastPrimary = role, primary
	c.mu.Unlock()
	if changed && c.cfg.OnRole != nil {
		c.roleMu.Lock()
		defer c.roleMu.Unlock()
		c.cfg.OnRole(role, primary)
	}
}

// checkFailover promotes this replica if its shard lost its primary, and
// demotes this primary if another primary of the shard has a newer epoch.
func (c *Cluster) checkFailover(ctx context.Context) {
	c.failoverMu.Lock()
	defer c.failoverMu.Unlock()
	if c.leaving.Load() {
		return
	}
	v := c.view.Load()
	self := v.Self
	p, hasPrimary := v.Primaries[self.Shard]
	switch self.Role {
	case Primary:
		if hasPrimary && p.ID != self.ID {
			c.log.Warn("demoting to replica: shard has a newer primary", "primary", p.ID, "epoch", p.Epoch)
			c.members.UpdateSelf(func(m *Member) { m.Role = Replica })
			c.refresh()
			return
		}
		if c.cfg.ReplPosition == nil {
			return
		}
		// The replicas' positions change without a new view, so look again.
		if r, ok := c.members.View(c.cfg.VNodes).Superseded(c.cfg.ReplPosition().ReplID); ok {
			c.log.Warn("stepping down: a replica has data that this primary has lost", "replica", r.ID, "from", r.ReplFrom, "epoch", r.ReplEpoch)
			c.members.UpdateSelf(func(m *Member) { m.Role = Replica })
			c.refresh()
		}
	case Replica:
		if !c.failoverDue(v, hasPrimary) || !c.isSuccessor(ctx, v) {
			return
		}
		c.mu.Lock()
		c.missingSince = time.Time{}
		c.mu.Unlock()
		c.promote("primary lost: promoting self")
	}
}

// promote makes this replica the primary of its shard.
func (c *Cluster) promote(why string) {
	epoch := c.nextEpoch()
	c.log.Warn(why, "shard", c.members.Self().Shard, "epoch", epoch)
	c.members.UpdateSelf(func(m *Member) { m.Role = Primary; m.Epoch = epoch })
	c.failovers.Add(1)
	c.refresh()
}

// nextEpoch is the epoch in which this replica takes over. One with a complete
// copy skips an epoch. If a partition has another replica take over at the same
// time, and that one has nothing, for example because it was the primary and has
// restarted, the one with the data wins when they meet again.
func (c *Cluster) nextEpoch() uint64 {
	epoch := c.members.MaxEpoch(c.members.Self().Shard) + 1
	if c.cfg.ReplPosition != nil && c.cfg.ReplPosition().ReplID != "" {
		epoch++
	}
	return epoch
}

// failoverDue reports whether this replica's shard has been without a primary
// for long enough.
func (c *Cluster) failoverDue(v *View, hasPrimary bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if hasPrimary {
		c.missingSince = time.Time{}
		return false
	}
	if !c.sawPrimary {
		return false // never had a primary: still joining
	}
	if c.missingSince.IsZero() {
		c.missingSince = time.Now()
	}
	return time.Since(c.missingSince) >= c.cfg.FailoverDelay || c.primaryLeft(v.Self.Shard)
}

// isSuccessor reports whether this replica is the one to take over. Gossiped
// offsets may be a few rounds old, so it first exchanges digests with the
// shard's other replicas directly; without the primary their offsets no
// longer move, and all of them reach the same answer.
func (c *Cluster) isSuccessor(ctx context.Context, v *View) bool {
	c.exchange(ctx, v.Replicas[v.Self.Shard])
	if _, ok := c.view.Load().Primaries[v.Self.Shard]; ok {
		return false // another replica was faster, or the primary is back
	}
	s, ok := c.members.Successor(v.Self.Shard)
	return ok && s.ID == v.Self.ID
}

// primaryLeft reports whether the shard's last primary left gracefully, in
// which case a replica promotes without waiting.
func (c *Cluster) primaryLeft(shard string) bool {
	for _, m := range c.members.Members() {
		if m.Shard == shard && m.Role == Primary && m.Status == Gone {
			return true
		}
	}
	return false
}

// Leave is a graceful departure: whatever this node is the only one to have is
// given to somebody else first. A primary hands its shard to a replica as soon as
// one has everything. Without a replica, it moves its keys to their new owners. A
// replica leaves at once, unless its shard has lost its primary and nobody else
// has the data. ctx bounds the whole operation, and an error means that some keys
// may be lost.
func (c *Cluster) Leave(ctx context.Context) error {
	// A failover that is in progress decides whether this node is the primary.
	c.failoverMu.Lock()
	if c.holdsLastCopy(ctx) {
		// Do what a primary does, instead of waiting until it is my turn.
		c.promote("leaving with the only copy: promoting self")
	}
	c.refresh() // the view may be older than the last failover
	primary := c.view.Load().IsPrimary()
	if !primary {
		c.leaving.Store(true)
	}
	c.failoverMu.Unlock()
	evacuate := primary && !c.handOver(ctx)
	c.leaving.Store(true)
	if evacuate && c.cfg.OnEvacuate != nil {
		c.cfg.OnEvacuate()
	}
	c.members.UpdateSelf(func(m *Member) { m.Left = true })
	v := c.view.Load() // still with this node
	c.refresh()
	// Tell everyone directly instead of waiting for gossip to spread.
	c.exchange(ctx, v.Alive)
	var err error
	if evacuate {
		err = c.evacuate(ctx)
	}
	c.peers.Close()
	return err
}

// exchange gossips with these members directly, apart from this node itself.
func (c *Cluster) exchange(ctx context.Context, members []Member) {
	self := c.members.Self().ID
	var wg sync.WaitGroup
	for _, m := range members {
		if m.ID == self {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.gossipWith(ctx, m.Addr); err != nil {
				c.log.Debug("could not exchange digests", "peer", m.Addr, "err", err)
			}
		}()
	}
	wg.Wait()
}

// holdsLastCopy reports whether this node is a replica with the only good copy
// of its shard. That is so if the primary has just left or was restarted, and
// this node was about to take over.
func (c *Cluster) holdsLastCopy(ctx context.Context) bool {
	if c.cfg.ReplPosition == nil || c.members.Self().Role != Replica {
		return false
	}
	pos := c.cfg.ReplPosition()
	if pos.ReplID == "" {
		return false
	}
	v := c.view.Load()
	var shard []Member
	for _, m := range v.Alive {
		if m.Shard == v.Self.Shard {
			shard = append(shard, m)
		}
	}
	c.exchange(ctx, shard)
	v = c.view.Load()
	if p, ok := v.Primaries[v.Self.Shard]; ok {
		return pos.Epoch > p.Epoch || pos.Epoch == p.Epoch && pos.Primary == p.ID && c.member(p.ID).ReplID != pos.ReplID
	}
	if c.hasCopy(v.Replicas[v.Self.Shard], pos) {
		return false
	}
	s, ok := c.members.Successor(v.Self.Shard)
	return ok && s.ID == v.Self.ID
}

// member returns what this node knows about a member by now. A view is only as
// recent as the last change of the layout, and replication goes on without one.
func (c *Cluster) member(id string) Member {
	for _, m := range c.members.Members() {
		if m.ID == id && m.Status == Alive {
			return m.Member
		}
	}
	return Member{}
}

// hasCopy reports whether one of the members, apart from this node, is known to
// have everything up to a position.
func (c *Cluster) hasCopy(members []Member, pos Position) bool {
	self := c.members.Self().ID
	return slices.ContainsFunc(members, func(m Member) bool {
		now := c.member(m.ID)
		return m.ID != self && now.ReplID == pos.ReplID && now.ReplOffset >= pos.Offset
	})
}

// handOver waits until a replica has everything that this primary has, so that it
// can take over without a loss. It reports false if there is no replica, or none
// that gets that far in half of the time that ctx allows. Until a replica follows,
// which can take a while after a restart, the node goes on as the primary. Then it
// takes no more writes, so that the replica can catch up.
func (c *Cluster) handOver(ctx context.Context) bool {
	replicas := func(v *View) []Member { return v.Replicas[v.Self.Shard] }
	if c.cfg.ReplPosition == nil {
		return len(replicas(c.view.Load())) > 0
	}
	limit := 10 * time.Second
	if end, ok := ctx.Deadline(); ok {
		limit = time.Until(end) / 2
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	// A replica may have come back that this node has not heard of yet.
	c.exchange(ctx, c.view.Load().Alive)
	for pause := 5 * time.Millisecond; ; pause = min(2*pause, 200*time.Millisecond) {
		v := c.view.Load()
		if !v.IsPrimary() {
			return true // somebody else has taken over
		}
		if len(replicas(v)) == 0 {
			return false
		}
		before := c.cfg.ReplPosition()
		c.exchange(ctx, replicas(v))
		if _, ok := c.members.View(c.cfg.VNodes).Superseded(before.ReplID); ok {
			return true // a replica has what this node has lost in a restart
		}
		// A write that was already on its way when the node stopped to take more
		// changes the position.
		if c.leaving.Load() && before == c.cfg.ReplPosition() && c.hasCopy(replicas(v), before) {
			return true
		}
		if !c.leaving.Load() && c.hasCopy(replicas(v), Position{ReplID: before.ReplID}) {
			if c.cfg.OnHandover != nil {
				c.cfg.OnHandover()
			}
			c.leaving.Store(true)
			continue
		}
		select {
		case <-ctx.Done():
			c.log.Warn("no replica has a complete copy, moving the keys to other shards")
			return false
		case <-time.After(pause):
		}
	}
}

// evacuate moves all keys of a node that has left to their new owners. It tries
// again until ctx is done or there is nobody to give them to.
func (c *Cluster) evacuate(ctx context.Context) error {
	for pause := 50 * time.Millisecond; ; pause = min(2*pause, 200*time.Millisecond) {
		err := c.rebalance(ctx, true)
		n := c.store.Len()
		if n == 0 {
			return nil
		}
		err = errors.Join(fmt.Errorf("%d keys could not be handed off", n), err)
		if len(c.view.Load().Alive) == 0 {
			return err
		}
		c.log.Warn("handoff incomplete, trying again", "err", err)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(pause):
		}
	}
}

func (c *Cluster) rebalanceLoop(ctx context.Context) {
	t := time.NewTicker(c.cfg.RebalanceInterval)
	defer t.Stop()
	var again <-chan time.Time // set if the last attempt was incomplete
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.kick:
		case <-t.C:
		case <-again:
		}
		again = nil
		if c.leaving.Load() {
			continue
		}
		if err := c.rebalance(ctx, false); err != nil {
			c.log.Warn("rebalance incomplete", "err", err)
			// The owner may not know yet that it is the owner.
			again = time.After(c.cfg.GossipInterval)
		}
	}
}

// rebalance sends every local key that this node no longer owns to its
// owner's primary. Keys are restored with NX semantics, so a value the
// owner already has (written there after the ring changed) wins, and the
// local copy is removed only if it was not overwritten in the meantime.
//
// evacuating says that the node has left and gives away all it has, also to a new
// primary of its own shard. Otherwise that one has a copy already, and may still be
// following this node: deleting a key here would delete it there, too.
func (c *Cluster) rebalance(ctx context.Context, evacuating bool) error {
	v := c.view.Load()
	if v.Self.Role != Primary && !evacuating {
		return nil // replicas mirror their primary
	}
	if v.Ring.Len() == 0 {
		return nil
	}
	c.rebalances.Add(1)
	type batch struct {
		items []store.Item
	}
	var firstErr error
	for i := range c.store.ShardCount() {
		items, _ := c.store.SnapshotShard(i)
		byAddr := map[string]*batch{}
		for _, it := range items {
			p, ok := v.PrimaryOf([]byte(it.Key))
			if !ok {
				continue
			}
			// The other primary of our own shard has taken over, and this node
			// is about to become its replica and to copy everything from it.
			if p.Shard == v.Self.Shard && !evacuating {
				continue
			}
			b := byAddr[p.Addr]
			if b == nil {
				b = &batch{}
				byAddr[p.Addr] = b
			}
			b.items = append(b.items, it)
		}
		for addr, b := range byAddr {
			for start := 0; start < len(b.items); start += c.cfg.MigrateBatch {
				end := min(start+c.cfg.MigrateBatch, len(b.items))
				if err := c.migrate(ctx, addr, b.items[start:end]); err != nil {
					c.migrateErrors.Add(1)
					if firstErr == nil {
						firstErr = fmt.Errorf("migrate to %s: %w", addr, err)
					}
					break
				}
			}
		}
	}
	return firstErr
}

func (c *Cluster) migrate(ctx context.Context, addr string, items []store.Item) error {
	cmds := make([][][]byte, len(items))
	for i, it := range items {
		cmds[i] = [][]byte{[]byte("DCACHE.RESTORE"), []byte(it.Key), []byte(strconv.FormatInt(it.ExpireAt, 10)), it.Val}
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	replies, err := c.peers.Pipeline(ctx, addr, cmds)
	if err != nil {
		return err
	}
	// This node may have become a replica while it waited for the replies. Its
	// keys are then a copy of what its primary has, and not its own to delete.
	c.roleMu.RLock()
	defer c.roleMu.RUnlock()
	if c.members.Self().Role != Primary {
		return errors.New("not a primary any more")
	}
	for i, r := range replies {
		if r.Type == '-' {
			return fmt.Errorf("%s", r.Str)
		}
		if c.view.Load().Owns([]byte(items[i].Key)) {
			continue // the layout has changed again, and the key is back here to stay
		}
		if c.store.DeleteIf(items[i].Key, items[i].Val) {
			c.migrated.Add(1)
		}
	}
	return nil
}
