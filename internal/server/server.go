// Package server is dcache's RESP front end: it accepts TCP connections,
// decodes pipelined requests, routes keys (answering MOVED for keys another
// cluster node owns), enforces read-only mode on replicas and dispatches to
// command handlers that operate on the store.
package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/resp"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Version is reported by INFO and HELLO.
const Version = "0.1.0"

// RedisCompatVersion is reported as redis_version: the Redis release whose
// command semantics dcache follows for the commands it implements.
const RedisCompatVersion = "7.2.0"

// Router decides which node serves a key. Locate returns local=true when
// this node may serve the key for the given access; otherwise addr is the
// node to redirect the client to. replicaOK is set for reads on
// connections that sent READONLY, which replicas may serve (Redis Cluster
// semantics). A nil Router means single-node mode.
type Router interface {
	Locate(key []byte, write, replicaOK bool) (addr string, local bool)
}

// Observer receives per-command measurements (Prometheus in production).
type Observer interface {
	Command(name string, d time.Duration)
	ConnOpened()
	ConnClosed()
	Rejected()
}

type nopObserver struct{}

func (nopObserver) Command(string, time.Duration) {}
func (nopObserver) ConnOpened()                   {}
func (nopObserver) ConnClosed()                   {}
func (nopObserver) Rejected()                     {}

// Config configures a Server.
type Config struct {
	Store      *store.Store
	Router     Router
	Observer   Observer
	Logger     *slog.Logger
	MaxClients int    // 0 means unlimited
	NodeID     string // reported in INFO
	// InfoExtra lets the cluster and replication layers add INFO sections.
	InfoExtra func(section string) []string
}

// Server serves the RESP protocol.
type Server struct {
	store      *store.Store
	router     Router
	obs        Observer
	log        *slog.Logger
	maxClients int
	nodeID     string
	infoExtra  func(string) []string
	commands   map[string]*Command
	started    time.Time

	readOnly   atomic.Bool
	term       atomic.Uint64 // goes up when the server stops accepting writes
	ctx        context.Context
	cancel     context.CancelFunc
	nextID     atomic.Int64
	totalConns atomic.Uint64
	totalCmds  atomic.Uint64
	rejected   atomic.Uint64
	mu         sync.Mutex
	listeners  []net.Listener
	conns      map[*Conn]struct{}
	wg         sync.WaitGroup
	closed     atomic.Bool
}

// New creates a server with the built-in command table.
func New(cfg Config) *Server {
	s := &Server{
		store:      cfg.Store,
		router:     cfg.Router,
		obs:        cfg.Observer,
		log:        cfg.Logger,
		maxClients: cfg.MaxClients,
		nodeID:     cfg.NodeID,
		infoExtra:  cfg.InfoExtra,
		commands:   map[string]*Command{},
		conns:      map[*Conn]struct{}{},
		started:    time.Now(),
	}
	if s.obs == nil {
		s.obs = nopObserver{}
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	s.term.Store(1)
	s.ctx, s.cancel = context.WithCancel(context.Background())
	registerBuiltins(s)
	return s
}

// Store returns the server's keyspace.
func (s *Server) Store() *store.Store { return s.store }

// SetRouter installs or replaces the key router.
func (s *Server) SetRouter(r Router) { s.router = r }

// SetReadOnly makes the server reject write commands (replica mode).
func (s *Server) SetReadOnly(ro bool) {
	if was := s.readOnly.Swap(ro); ro && !was {
		s.term.Add(1)
	}
}

// ReadOnly reports whether writes are rejected.
func (s *Server) ReadOnly() bool { return s.readOnly.Load() }

// Serve accepts connections on l until Close is called.
func (s *Server) Serve(l net.Listener) error {
	s.mu.Lock()
	if s.closed.Load() {
		s.mu.Unlock()
		_ = l.Close()
		return net.ErrClosed
	}
	s.listeners = append(s.listeners, l)
	s.mu.Unlock()
	var delay time.Duration
	for {
		nc, err := l.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				delay = min(max(delay*2, 5*time.Millisecond), time.Second)
				time.Sleep(delay)
				continue
			}
			return err
		}
		delay = 0
		s.handle(nc)
	}
}

// ListenAndServe listens on addr and serves.
func (s *Server) ListenAndServe(addr string) error {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(l)
}

func (s *Server) handle(nc net.Conn) {
	s.mu.Lock()
	if s.closed.Load() { // accepted at the last moment; Close does not see it
		s.mu.Unlock()
		_ = nc.Close()
		return
	}
	if s.maxClients > 0 && len(s.conns) >= s.maxClients {
		s.mu.Unlock()
		s.rejected.Add(1)
		s.obs.Rejected()
		_, _ = nc.Write([]byte("-ERR max number of clients reached\r\n"))
		_ = nc.Close()
		return
	}
	if tc, ok := nc.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
		_ = tc.SetKeepAlive(true)
	}
	c := newConn(s, nc)
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()
	s.totalConns.Add(1)
	s.obs.ConnOpened()
	go func() {
		defer s.wg.Done()
		c.serve()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		s.obs.ConnClosed()
	}()
}

// Close stops listeners and closes every connection, then waits for
// connection goroutines to exit or ctx to expire.
func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed.Store(true)
	s.cancel()
	for _, l := range s.listeners {
		_ = l.Close()
	}
	for c := range s.conns {
		c.close()
	}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ClientCount returns the number of open client connections.
func (s *Server) ClientCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// Conn is one client connection.
type Conn struct {
	srv      *Server
	nc       net.Conn
	r        *resp.Reader
	w        *resp.Writer
	id       int64
	name     string
	created  time.Time
	quit     bool
	hijacked bool
	readonly bool // READONLY was sent: reads may be served by a replica
	lastCmd  string
	keyBuf   [4][]byte // reused backing array for a command's keys
	// writeTerm is the server's term at the first write that WAIT has not
	// confirmed yet, 0 if there is none.
	writeTerm uint64
}

func newConn(s *Server, nc net.Conn) *Conn {
	return &Conn{
		srv:     s,
		nc:      nc,
		r:       resp.NewReader(nc),
		w:       resp.NewWriter(nc),
		id:      s.nextID.Add(1),
		created: time.Now(),
	}
}

func (c *Conn) close() { _ = c.nc.Close() }

// W is the reply writer of the connection.
func (c *Conn) W() *resp.Writer { return c.w }

// Server returns the connection's server.
func (c *Conn) Server() *Server { return c.srv }

// RemoteAddr is the client's address.
func (c *Conn) RemoteAddr() net.Addr { return c.nc.RemoteAddr() }

// Hijack takes the connection away from the request loop, which returns
// once the current handler finishes. Replication uses it to turn a client
// connection into a replication stream.
func (c *Conn) Hijack() (net.Conn, *resp.Reader, *resp.Writer) {
	c.hijacked = true
	return c.nc, c.r, c.w
}

// Block prepares the connection for a handler that waits for something other
// than the client. It sends the replies to earlier commands of the pipeline, which
// the client may need, and returns a context that ends when the client
// disconnects or the server closes. The handler must call stop before it returns.
func (c *Conn) Block() (ctx context.Context, stop func()) {
	ctx, cancel := context.WithCancel(c.srv.ctx)
	if c.w.Flush() != nil {
		cancel()
		return ctx, func() {}
	}
	watching := make(chan struct{})
	go func() {
		defer close(watching)
		for {
			// Further commands may arrive; they stay in the buffer. Once it is
			// full, a disconnect goes unnoticed until the handler is done.
			if err := c.r.AwaitInput(); err != nil {
				if !errors.Is(err, bufio.ErrBufferFull) {
					cancel()
				}
				return
			}
		}
	}()
	return ctx, func() {
		_ = c.nc.SetReadDeadline(time.Unix(1, 0))
		<-watching
		_ = c.nc.SetReadDeadline(time.Time{})
		cancel()
	}
}

// LostWrites reports whether the server was demoted since the client's first
// write that has not been confirmed. Such a write may be gone, even if the server
// accepts writes again.
func (c *Conn) LostWrites() bool {
	return c.writeTerm != 0 && c.writeTerm != c.srv.term.Load()
}

// ForgetWrites starts a new set of unconfirmed writes: the client has been told
// what became of the earlier ones.
func (c *Conn) ForgetWrites() { c.writeTerm = 0 }

func (c *Conn) serve() {
	defer func() {
		if !c.hijacked {
			c.close()
		}
	}()
	var last time.Time
	fresh := true
	for {
		args, err := c.r.ReadCommand()
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				c.w.Error("ERR Protocol error: " + strings.TrimPrefix(err.Error(), resp.ErrProtocol.Error()+": "))
				_ = c.w.Flush()
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		// One clock read per command: a command's latency runs from the end
		// of the previous command in the same pipelined batch (or from when
		// the batch arrived), so it covers decoding plus execution.
		if fresh {
			last = time.Now()
		}
		cmd := c.srv.dispatch(c, args)
		end := time.Now()
		if cmd != nil {
			c.srv.obs.Command(cmd.Name, end.Sub(last))
		}
		last = end
		fresh = false
		if c.hijacked {
			return
		}
		if c.quit {
			_ = c.w.Flush()
			return
		}
		// Flush once per batch of pipelined requests.
		if c.r.Buffered() == 0 {
			if c.w.Flush() != nil {
				return
			}
			fresh = true
		}
	}
}

// Command describes one command.
type Command struct {
	Name  string
	Arity int // > 0: exact argument count (incl. name); < 0: at least -Arity
	Write bool
	// FirstKey, LastKey and Step locate key arguments, as in Redis' COMMAND
	// output. FirstKey 0 means the command takes no keys. LastKey -1 means
	// the last argument.
	FirstKey, LastKey, Step int
	Handler                 func(c *Conn, args [][]byte)
}

// Register adds a command to the table, replacing any with the same name.
func (s *Server) Register(cmd *Command) {
	s.commands[strings.ToLower(cmd.Name)] = cmd
}

func (s *Server) lookup(name []byte) *Command {
	var buf [32]byte
	if len(name) > len(buf) {
		return nil
	}
	for i, ch := range name {
		if 'A' <= ch && ch <= 'Z' {
			ch += 'a' - 'A'
		}
		buf[i] = ch
	}
	return s.commands[string(buf[:len(name)])]
}

// keys appends the command's key arguments to buf.
func (cmd *Command) keys(args [][]byte, buf [][]byte) [][]byte {
	if cmd.FirstKey == 0 || len(args) <= cmd.FirstKey {
		return nil
	}
	last := cmd.LastKey
	if last < 0 {
		last = len(args) + last
	}
	if last >= len(args) {
		last = len(args) - 1
	}
	step := max(cmd.Step, 1)
	for i := cmd.FirstKey; i <= last; i += step {
		buf = append(buf, args[i])
	}
	return buf
}

// dispatch runs one command and returns it, or nil if it was rejected
// before its handler ran (unknown, wrong arity, redirected...).
func (s *Server) dispatch(c *Conn, args [][]byte) *Command {
	s.totalCmds.Add(1)
	cmd := s.lookup(args[0])
	if cmd == nil {
		c.w.Error(unknownCommand(args))
		return nil
	}
	c.lastCmd = cmd.Name
	if (cmd.Arity > 0 && len(args) != cmd.Arity) || (cmd.Arity < 0 && len(args) < -cmd.Arity) {
		c.w.Error(fmt.Sprintf("ERR wrong number of arguments for '%s' command", cmd.Name))
		return nil
	}
	var keys [][]byte
	if cmd.FirstKey != 0 && (s.router != nil || cmd.Write) {
		keys = cmd.keys(args, c.keyBuf[:0])
	}
	if cmd.Write && c.writeTerm == 0 {
		c.writeTerm = s.term.Load() // before the checks, so a demotion after them shows
	}
	// In cluster mode keyed writes are redirected to the primary instead.
	if cmd.Write && s.readOnly.Load() && (s.router == nil || len(keys) == 0) {
		c.w.Error("READONLY You can't write against a read only replica.")
		return nil
	}
	if r := s.router; r != nil && len(keys) > 0 {
		if !s.route(c, r, keys, cmd.Write, c.readonly && !cmd.Write) {
			return nil
		}
	}
	cmd.Handler(c, args)
	return cmd
}

// route checks that every key is served here. It writes MOVED or CROSSSLOT
// and returns false otherwise.
func (s *Server) route(c *Conn, r Router, keys [][]byte, write, replicaOK bool) bool {
	firstAddr, firstLocal := r.Locate(keys[0], write, replicaOK)
	for _, k := range keys[1:] {
		addr, local := r.Locate(k, write, replicaOK)
		if local != firstLocal || addr != firstAddr {
			c.w.Error("CROSSSLOT Keys in request don't hash to the same node (use {hash tags})")
			return false
		}
	}
	if firstLocal {
		return true
	}
	if firstAddr == "" {
		c.w.Error("CLUSTERDOWN The cluster has no node for this key")
		return false
	}
	c.w.Error(fmt.Sprintf("MOVED %d %s", slotOf(keys[0]), firstAddr))
	return false
}

func unknownCommand(args [][]byte) string {
	var b strings.Builder
	fmt.Fprintf(&b, "ERR unknown command '%s', with args beginning with: ", sanitize(args[0]))
	for _, a := range args[1:min(len(args), 4)] {
		fmt.Fprintf(&b, "'%s' ", sanitize(a))
	}
	return b.String()
}

// sanitize keeps error messages on one line and short.
func sanitize(b []byte) string {
	if len(b) > 128 {
		b = b[:128]
	}
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' {
			return ' '
		}
		return r
	}, string(b))
}
