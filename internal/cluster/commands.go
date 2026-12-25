package cluster

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/ring"
	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

func (c *Cluster) registerCommands() {
	c.srv.Register(&server.Command{Name: "dcache.gossip", Arity: 2, Handler: c.cmdGossip})
	c.srv.Register(&server.Command{Name: "dcache.restore", Arity: 4, Write: true, Handler: c.cmdRestore})
	c.srv.Register(&server.Command{Name: "dcache.topology", Arity: 1, Handler: c.cmdTopology})
	c.srv.Register(&server.Command{Name: "dcache.cluster", Arity: -2, Handler: c.cmdCluster})
}

// cmdGossip merges the sender's digest and answers with ours.
func (c *Cluster) cmdGossip(conn *server.Conn, args [][]byte) {
	var theirs []Member
	if err := json.Unmarshal(args[1], &theirs); err != nil {
		conn.W().Error("ERR invalid gossip payload")
		return
	}
	if c.members.Merge(theirs) {
		c.refresh()
	}
	out, _ := json.Marshal(c.digest())
	conn.W().Bulk(out)
}

// cmdRestore installs a migrated key unless the key already exists:
// DCACHE.RESTORE key expire-at-ms value. Replies 1 if stored, 0 if the
// existing value was kept. An already expired key counts as handled.
//
// The sender deletes its copy after either answer, so only the owner of the key may
// give one. Otherwise two nodes that disagree about the owner for a moment could
// send each other the same key, and both would delete it.
func (c *Cluster) cmdRestore(conn *server.Conn, args [][]byte) {
	if !c.view.Load().Owns(args[1]) {
		conn.W().Error("TRYAGAIN this node does not serve the key")
		return
	}
	at, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil || at < 0 {
		conn.W().Error("ERR invalid expire time")
		return
	}
	if at != 0 && at <= c.store.Now() {
		conn.W().Int(0)
		return
	}
	res, err := c.store.Set(string(args[1]), args[3], store.SetOptions{ExpireAt: at, NX: true})
	if err != nil {
		conn.W().Error(err.Error())
		return
	}
	if res.Written {
		conn.W().Int(1)
	} else {
		conn.W().Int(0)
	}
}

// Topology is the JSON document DCACHE.TOPOLOGY returns; the Go SDK builds
// its local ring from it.
type Topology struct {
	VNodes    int                 `json:"vnodes"`
	Primaries map[string]Member   `json:"primaries"` // shard -> primary
	Replicas  map[string][]Member `json:"replicas"`
}

func (c *Cluster) cmdTopology(conn *server.Conn, _ [][]byte) {
	v := c.view.Load()
	t := Topology{VNodes: v.Ring.VNodes(), Primaries: v.Primaries, Replicas: v.Replicas}
	out, _ := json.Marshal(t)
	conn.W().Bulk(out)
}

func hostPort(addr string) (string, int) {
	h, p, err := net.SplitHostPort(addr)
	if err != nil {
		return addr, 0
	}
	n, _ := strconv.Atoi(p)
	return h, n
}

func (c *Cluster) cmdCluster(conn *server.Conn, args [][]byte) {
	w := conn.W()
	sub := strings.ToLower(string(args[1]))
	v := c.view.Load()
	switch {
	case sub == "myid" && len(args) == 2:
		w.BulkString(v.Self.ID)
	case sub == "myshardid" && len(args) == 2:
		w.BulkString(v.Self.Shard)
	case sub == "info" && len(args) == 2:
		w.BulkString(c.clusterInfo(v))
	case sub == "nodes" && len(args) == 2:
		w.BulkString(c.clusterNodes(v))
	case sub == "slots" && len(args) == 2:
		c.clusterSlots(conn, v)
	case sub == "shards" && len(args) == 2:
		c.clusterShards(conn, v)
	case sub == "meet" && (len(args) == 4 || len(args) == 5):
		addr := net.JoinHostPort(string(args[2]), string(args[3]))
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := c.Meet(ctx, addr); err != nil {
			w.Error("ERR meet " + addr + ": " + err.Error())
			return
		}
		w.OK()
	case sub == "countkeysinslot" && len(args) == 3:
		slot, err := strconv.Atoi(string(args[2]))
		if err != nil || slot < 0 || slot >= ring.SlotCount {
			w.Error("ERR Invalid slot")
			return
		}
		n := 0
		for _, k := range c.store.Keys(nil) {
			if ring.Slot([]byte(k)) == slot {
				n++
			}
		}
		w.Int(int64(n))
	default:
		w.Error("ERR unknown subcommand or wrong number of arguments for 'cluster' command")
	}
}

func (c *Cluster) clusterInfo(v *View) string {
	state := "ok"
	if v.Ring.Len() == 0 {
		state = "fail"
	}
	st := c.Stats()
	lines := []string{
		"cluster_state:" + state,
		"cluster_slots_assigned:" + strconv.Itoa(map[bool]int{true: ring.SlotCount, false: 0}[v.Ring.Len() > 0]),
		"cluster_slots_ok:" + strconv.Itoa(map[bool]int{true: ring.SlotCount, false: 0}[v.Ring.Len() > 0]),
		"cluster_known_nodes:" + strconv.Itoa(len(v.Alive)),
		"cluster_size:" + strconv.Itoa(v.Ring.Len()),
		"cluster_current_epoch:" + strconv.FormatUint(c.members.MaxEpoch(v.Self.Shard), 10),
		"cluster_my_epoch:" + strconv.FormatUint(v.Self.Epoch, 10),
		"dcache_vnodes:" + strconv.Itoa(v.Ring.VNodes()),
		"dcache_keys_migrated:" + strconv.FormatUint(st.KeysMigrated, 10),
		"dcache_failovers:" + strconv.FormatUint(st.Failovers, 10),
	}
	return strings.Join(lines, "\r\n") + "\r\n"
}

// clusterNodes renders the Redis CLUSTER NODES format:
// <id> <ip:port@cport> <flags> <primary-id|-> <ping> <pong> <epoch> <link> <slot ranges...>
func (c *Cluster) clusterNodes(v *View) string {
	rangesByShard := map[string][]string{}
	for _, r := range v.Ring.SlotRanges() {
		s := strconv.Itoa(r.Start)
		if r.End != r.Start {
			s += "-" + strconv.Itoa(r.End)
		}
		rangesByShard[r.Node] = append(rangesByShard[r.Node], s)
	}
	var b strings.Builder
	for _, m := range c.members.Members() {
		if m.Left {
			continue
		}
		_, port := hostPort(m.Addr)
		var flags []string
		if m.ID == v.Self.ID {
			flags = append(flags, "myself")
		}
		p, isPrimary := v.Primaries[m.Shard]
		isPrimary = isPrimary && p.ID == m.ID
		primaryID := "-"
		if isPrimary {
			flags = append(flags, "master")
		} else {
			flags = append(flags, "slave")
			if p.ID != "" {
				primaryID = p.ID
			}
		}
		link := "connected"
		if m.Status != Alive {
			flags = append(flags, "fail")
			link = "disconnected"
		}
		fmt.Fprintf(&b, "%s %s@%d %s %s 0 %d %d %s", m.ID, m.Addr, port+10000, strings.Join(flags, ","),
			primaryID, m.LastSeen.UnixMilli(), m.Epoch, link)
		if isPrimary && m.Status == Alive {
			for _, r := range rangesByShard[m.Shard] {
				b.WriteString(" " + r)
			}
		}
		b.WriteString("\n")
	}
	return b.String()
}

func writeNode(w interface {
	ArrayHeader(int)
	BulkString(string)
	Int(int64)
}, m Member) {
	h, p := hostPort(m.Addr)
	w.ArrayHeader(3)
	w.BulkString(h)
	w.Int(int64(p))
	w.BulkString(m.ID)
}

// clusterSlots renders CLUSTER SLOTS: one entry per contiguous slot range,
// listing the shard's primary then its replicas.
func (c *Cluster) clusterSlots(conn *server.Conn, v *View) {
	w := conn.W()
	ranges := v.Ring.SlotRanges()
	w.ArrayHeader(len(ranges))
	for _, r := range ranges {
		reps := v.Replicas[r.Node]
		w.ArrayHeader(3 + len(reps))
		w.Int(int64(r.Start))
		w.Int(int64(r.End))
		writeNode(w, v.Primaries[r.Node])
		for _, rep := range reps {
			writeNode(w, rep)
		}
	}
}

// clusterShards renders CLUSTER SHARDS (Redis 7 format).
func (c *Cluster) clusterShards(conn *server.Conn, v *View) {
	w := conn.W()
	slotsByShard := map[string][]ring.SlotRange{}
	for _, r := range v.Ring.SlotRanges() {
		slotsByShard[r.Node] = append(slotsByShard[r.Node], r)
	}
	shards := v.Ring.Nodes()
	w.ArrayHeader(len(shards))
	for _, s := range shards {
		w.ArrayHeader(4)
		w.BulkString("slots")
		rs := slotsByShard[s]
		w.ArrayHeader(2 * len(rs))
		for _, r := range rs {
			w.Int(int64(r.Start))
			w.Int(int64(r.End))
		}
		w.BulkString("nodes")
		nodes := append([]Member{v.Primaries[s]}, v.Replicas[s]...)
		w.ArrayHeader(len(nodes))
		for i, m := range nodes {
			h, p := hostPort(m.Addr)
			role := "replica"
			if i == 0 {
				role = "master"
			}
			w.ArrayHeader(14)
			w.BulkString("id")
			w.BulkString(m.ID)
			w.BulkString("port")
			w.Int(int64(p))
			w.BulkString("ip")
			w.BulkString(h)
			w.BulkString("endpoint")
			w.BulkString(h)
			w.BulkString("role")
			w.BulkString(role)
			w.BulkString("replication-offset")
			w.Int(0)
			w.BulkString("health")
			w.BulkString("online")
		}
	}
}
