package cluster

import (
	"context"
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
		if _, err := st.Set("k", []byte("v"), store.SetOptions{}); err != nil {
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
		err = c.migrate(ctx, l.Addr().String(), []store.Item{{Key: "k", Val: []byte("v")}})
		if (err != nil) != demoted {
			t.Errorf("demoted %v: %v", demoted, err)
		}
		if kept := st.Exists("k") == 1; kept != demoted {
			t.Errorf("demoted %v: key kept %v", demoted, kept)
		}
		c.peers.Close()
		_ = owner.Close(ctx)
		cancel()
	}
}
