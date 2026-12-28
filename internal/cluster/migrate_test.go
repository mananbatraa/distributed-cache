package cluster

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// A primary that is replaced while it hands keys to their owner becomes a replica
// and copies everything from the new primary. The end of the old migration must
// not delete keys from that copy.
func TestMigrationDoesNotDeleteFromAReplica(t *testing.T) {
	for _, demoted := range []bool{false, true} {
		st := store.New(store.Config{})
		c, err := New(Config{Self: member("a", "a", Primary, 0)}, server.New(server.Config{Store: st}), st)
		if err != nil {
			t.Fatal(err)
		}
		// The key belongs to another shard.
		c.members.Merge([]Member{member("b", "b", Primary, 0)})
		c.refresh()
		key := ""
		for i := 0; key == "" || c.View().Owns([]byte(key)); i++ {
			key = fmt.Sprint("k", i)
		}
		if _, err := st.Set(key, []byte("v"), store.SetOptions{}); err != nil {
			t.Fatal(err)
		}

		owner := server.New(server.Config{Store: store.New(store.Config{}), MaxClients: 10})
		owner.Register(&server.Command{Name: "dcache.restore", Arity: 4, Handler: func(conn *server.Conn, _ [][]byte) {
			if demoted {
				c.members.UpdateSelf(func(m *Member) { m.Role = Replica })
				c.refresh()
			}
			conn.W().Int(1)
		}})
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = owner.Serve(l) }()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = c.migrate(ctx, l.Addr().String(), []store.Item{{Key: key, Val: []byte("v")}})
		if (err != nil) != demoted {
			t.Errorf("demoted %v: %v", demoted, err)
		}
		if kept := st.Exists(key) == 1; kept != demoted {
			t.Errorf("demoted %v: key kept %v", demoted, kept)
		}
		c.peers.Close()
		_ = owner.Close(ctx)
		cancel()
	}
}

// Two nodes that disagree about the owner of a key must not both give it away: the
// receiver refuses what it does not own, and the sender keeps what it owns by now.
func TestKeysAreNotLostBetweenTwoViews(t *testing.T) {
	st := store.New(store.Config{})
	srv := server.New(server.Config{Store: st, MaxClients: 10})
	c, err := New(Config{Self: member("a", "a", Primary, 0)}, srv, st)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(l) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer func() { _ = srv.Close(ctx) }()
	defer c.peers.Close()
	if _, err := st.Set("k", []byte("v"), store.SetOptions{}); err != nil {
		t.Fatal(err)
	}
	restore := func() error {
		_, err := c.peers.Do(ctx, l.Addr().String(), []byte("DCACHE.RESTORE"), []byte("k"), []byte("0"), []byte("v"))
		return err
	}

	// It owns every key, so it takes them, and does not delete one that was on its way to somebody else.
	if err := restore(); err != nil {
		t.Errorf("the owner refused a key: %v", err)
	}
	if err := c.migrate(ctx, l.Addr().String(), []store.Item{{Key: "k", Val: []byte("v")}}); err != nil {
		t.Error(err)
	}
	if st.Exists("k") != 1 {
		t.Error("the owner deleted a key")
	}

	c.members.UpdateSelf(func(m *Member) { m.Left = true })
	c.refresh()
	if err := restore(); err == nil {
		t.Error("a node that has left accepted a key")
	}
	if err := c.migrate(ctx, l.Addr().String(), []store.Item{{Key: "k", Val: []byte("v")}}); err == nil || st.Exists("k") != 1 {
		t.Errorf("a key was deleted although nobody took it (%v)", err)
	}
}

// A primary that has handed its shard to a replica keeps its copy. The replica may still
// be following it, and would delete whatever this node deletes.
func TestNothingIsMovedToTheSuccessor(t *testing.T) {
	for _, evacuating := range []bool{false, true} {
		st := store.New(store.Config{})
		c, err := New(Config{Self: member("a", "s", Primary, 0)}, server.New(server.Config{Store: st}), st)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Set("k", []byte("v"), store.SetOptions{}); err != nil {
			t.Fatal(err)
		}
		received := 0
		next := server.New(server.Config{Store: store.New(store.Config{}), MaxClients: 10})
		next.Register(&server.Command{Name: "dcache.restore", Arity: 4, Handler: func(conn *server.Conn, _ [][]byte) {
			received++
			conn.W().Int(0) // it has the key
		}})
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = next.Serve(l) }()

		c.leaving.Store(true)
		c.members.UpdateSelf(func(m *Member) { m.Left = true })
		successor := member("b", "s", Primary, 1)
		successor.Addr = l.Addr().String()
		c.members.Merge([]Member{successor})
		c.refresh()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.rebalance(ctx, evacuating); err != nil {
			t.Error(err)
		}
		if moved := st.Exists("k") == 0; moved != evacuating || (received == 1) != evacuating {
			t.Errorf("evacuating %v: moved %v, %d keys received", evacuating, moved, received)
		}
		c.peers.Close()
		_ = next.Close(ctx)
		cancel()
	}
}
