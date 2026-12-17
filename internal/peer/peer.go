// Package peer is a minimal RESP client used for node-to-node traffic
// (gossip, key migration, replication handshakes). It keeps one lazily
// dialed connection per address and supports pipelining.
package peer

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/resp"
)

// ErrReply is wrapped by errors that the remote node returned as RESP
// error replies (as opposed to network errors).
var ErrReply = errors.New("remote error")

// Conn is a single RESP connection. It is not safe for concurrent use;
// Client serialises access.
type Conn struct {
	nc net.Conn
	r  *resp.Reader
	w  *resp.Writer
}

// Dial connects to addr.
func Dial(ctx context.Context, addr string) (*Conn, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return NewConn(nc), nil
}

// NewConn wraps an established connection.
func NewConn(nc net.Conn) *Conn {
	return &Conn{nc: nc, r: resp.NewReader(nc), w: resp.NewWriter(nc)}
}

// Close closes the connection.
func (c *Conn) Close() error { return c.nc.Close() }

// NetConn exposes the underlying connection (replication takes it over).
func (c *Conn) NetConn() net.Conn { return c.nc }

// Reader exposes the buffered reader so a caller that takes over the
// connection does not lose bytes already buffered.
func (c *Conn) Reader() *resp.Reader { return c.r }

// Writer exposes the buffered writer.
func (c *Conn) Writer() *resp.Writer { return c.w }

func deadline(ctx context.Context) time.Time {
	if d, ok := ctx.Deadline(); ok {
		return d
	}
	return time.Now().Add(10 * time.Second)
}

// Do sends one command and reads its reply. RESP error replies are
// returned as errors wrapping ErrReply.
func (c *Conn) Do(ctx context.Context, args ...[]byte) (resp.Value, error) {
	vals, err := c.Pipeline(ctx, [][][]byte{args})
	if err != nil {
		return resp.Value{}, err
	}
	if vals[0].Type == resp.Error {
		return vals[0], fmt.Errorf("%w: %s", ErrReply, vals[0].Str)
	}
	return vals[0], nil
}

// Pipeline sends all commands, then reads all replies. Error replies are
// returned as values; only I/O and protocol failures produce an error.
func (c *Conn) Pipeline(ctx context.Context, cmds [][][]byte) ([]resp.Value, error) {
	_ = c.nc.SetDeadline(deadline(ctx))
	for _, args := range cmds {
		c.w.Command(args...)
	}
	if err := c.w.Flush(); err != nil {
		return nil, err
	}
	out := make([]resp.Value, len(cmds))
	for i := range cmds {
		v, err := c.r.ReadValue()
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// Args converts strings to a command argument list.
func Args(parts ...string) [][]byte {
	out := make([][]byte, len(parts))
	for i, p := range parts {
		out[i] = []byte(p)
	}
	return out
}

// Client keeps one connection per address and redials after failures.
type Client struct {
	mu    sync.Mutex
	conns map[string]*clientConn
}

type clientConn struct {
	mu sync.Mutex
	c  *Conn
}

// NewClient returns an empty client.
func NewClient() *Client { return &Client{conns: map[string]*clientConn{}} }

func (cl *Client) slot(addr string) *clientConn {
	cl.mu.Lock()
	defer cl.mu.Unlock()
	cc := cl.conns[addr]
	if cc == nil {
		cc = &clientConn{}
		cl.conns[addr] = cc
	}
	return cc
}

// Pipeline runs cmds on addr's connection, dialing if needed. A network
// failure drops the connection so the next call redials.
func (cl *Client) Pipeline(ctx context.Context, addr string, cmds [][][]byte) ([]resp.Value, error) {
	cc := cl.slot(addr)
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.c == nil {
		c, err := Dial(ctx, addr)
		if err != nil {
			return nil, err
		}
		cc.c = c
	}
	vals, err := cc.c.Pipeline(ctx, cmds)
	if err != nil {
		_ = cc.c.Close()
		cc.c = nil
	}
	return vals, err
}

// Do runs one command on addr.
func (cl *Client) Do(ctx context.Context, addr string, args ...[]byte) (resp.Value, error) {
	vals, err := cl.Pipeline(ctx, addr, [][][]byte{args})
	if err != nil {
		return resp.Value{}, err
	}
	if vals[0].Type == resp.Error {
		return vals[0], fmt.Errorf("%w: %s", ErrReply, vals[0].Str)
	}
	return vals[0], nil
}

// Forget closes and removes the connection to addr.
func (cl *Client) Forget(addr string) {
	cl.mu.Lock()
	cc := cl.conns[addr]
	delete(cl.conns, addr)
	cl.mu.Unlock()
	if cc != nil {
		cc.mu.Lock()
		if cc.c != nil {
			_ = cc.c.Close()
		}
		cc.mu.Unlock()
	}
}

// Close closes all connections.
func (cl *Client) Close() {
	cl.mu.Lock()
	addrs := make([]string, 0, len(cl.conns))
	for a := range cl.conns {
		addrs = append(addrs, a)
	}
	cl.mu.Unlock()
	for _, a := range addrs {
		cl.Forget(a)
	}
}
