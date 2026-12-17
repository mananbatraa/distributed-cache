package server

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/ring"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

const (
	errSyntax = "ERR syntax error"
	errNotInt = "ERR value is not an integer or out of range"
)

func slotOf(key []byte) int { return ring.Slot(key) }

func registerBuiltins(s *Server) {
	for _, c := range []*Command{
		// connection
		{Name: "ping", Arity: -1, Handler: cmdPing},
		{Name: "echo", Arity: 2, Handler: cmdEcho},
		{Name: "quit", Arity: -1, Handler: cmdQuit},
		{Name: "hello", Arity: -1, Handler: cmdHello},
		{Name: "select", Arity: 2, Handler: cmdSelect},
		{Name: "client", Arity: -2, Handler: cmdClient},
		{Name: "command", Arity: -1, Handler: cmdCommand},
		{Name: "readonly", Arity: 1, Handler: func(c *Conn, _ [][]byte) { c.readonly = true; c.w.OK() }},
		{Name: "readwrite", Arity: 1, Handler: func(c *Conn, _ [][]byte) { c.readonly = false; c.w.OK() }},
		// server
		{Name: "info", Arity: -1, Handler: cmdInfo},
		{Name: "dbsize", Arity: 1, Handler: cmdDBSize},
		{Name: "flushdb", Arity: -1, Write: true, Handler: cmdFlush},
		{Name: "flushall", Arity: -1, Write: true, Handler: cmdFlush},
		{Name: "time", Arity: 1, Handler: cmdTime},
		{Name: "config", Arity: -2, Handler: cmdConfig},
		{Name: "keys", Arity: 2, Handler: cmdKeys},
		{Name: "scan", Arity: -2, Handler: cmdScan},
		// keys
		{Name: "type", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdType},
		{Name: "del", Arity: -2, Write: true, FirstKey: 1, LastKey: -1, Step: 1, Handler: cmdDel},
		{Name: "unlink", Arity: -2, Write: true, FirstKey: 1, LastKey: -1, Step: 1, Handler: cmdDel},
		{Name: "exists", Arity: -2, FirstKey: 1, LastKey: -1, Step: 1, Handler: cmdExists},
		{Name: "expire", Arity: -3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: expireCmd(time.Second, false)},
		{Name: "pexpire", Arity: -3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: expireCmd(time.Millisecond, false)},
		{Name: "expireat", Arity: -3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: expireCmd(time.Second, true)},
		{Name: "pexpireat", Arity: -3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: expireCmd(time.Millisecond, true)},
		{Name: "ttl", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: ttlCmd(false, false)},
		{Name: "pttl", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: ttlCmd(true, false)},
		{Name: "expiretime", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: ttlCmd(false, true)},
		{Name: "pexpiretime", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: ttlCmd(true, true)},
		{Name: "persist", Arity: 2, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdPersist},
		// strings
		{Name: "get", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdGet},
		{Name: "set", Arity: -3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdSet},
		{Name: "setnx", Arity: 3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdSetNX},
		{Name: "setex", Arity: 4, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: setexCmd(time.Second)},
		{Name: "psetex", Arity: 4, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: setexCmd(time.Millisecond)},
		{Name: "getset", Arity: 3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdGetSet},
		{Name: "getdel", Arity: 2, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdGetDel},
		{Name: "getex", Arity: -2, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdGetEx},
		{Name: "mget", Arity: -2, FirstKey: 1, LastKey: -1, Step: 1, Handler: cmdMGet},
		{Name: "mset", Arity: -3, Write: true, FirstKey: 1, LastKey: -1, Step: 2, Handler: cmdMSet},
		{Name: "msetnx", Arity: -3, Write: true, FirstKey: 1, LastKey: -1, Step: 2, Handler: cmdMSetNX},
		{Name: "incr", Arity: 2, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: incrCmd(1, false)},
		{Name: "decr", Arity: 2, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: incrCmd(-1, false)},
		{Name: "incrby", Arity: 3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: incrCmd(1, true)},
		{Name: "decrby", Arity: 3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: incrCmd(-1, true)},
		{Name: "append", Arity: 3, Write: true, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdAppend},
		{Name: "strlen", Arity: 2, FirstKey: 1, LastKey: 1, Step: 1, Handler: cmdStrlen},
		// cluster helpers
		{Name: "cluster", Arity: -2, Handler: cmdCluster},
	} {
		s.Register(c)
	}
}

func eq(a []byte, s string) bool { return strings.EqualFold(string(a), s) }

func writeStoreErr(c *Conn, err error) { c.w.Error(err.Error()) }

// ---- connection commands ----

func cmdPing(c *Conn, args [][]byte) {
	switch len(args) {
	case 1:
		c.w.SimpleString("PONG")
	case 2:
		c.w.Bulk(args[1])
	default:
		c.w.Error("ERR wrong number of arguments for 'ping' command")
	}
}

func cmdEcho(c *Conn, args [][]byte) { c.w.Bulk(args[1]) }

func cmdQuit(c *Conn, _ [][]byte) {
	c.w.OK()
	c.quit = true
}

// cmdHello only speaks RESP2. Clients such as go-redis send HELLO 3 first
// and fall back to RESP2 when it fails with NOPROTO.
func cmdHello(c *Conn, args [][]byte) {
	i := 1
	if len(args) > 1 {
		v, err := strconv.Atoi(string(args[1]))
		if err != nil {
			c.w.Error("ERR Protocol version is not an integer or out of range")
			return
		}
		if v != 2 {
			c.w.Error("NOPROTO unsupported protocol version")
			return
		}
		i = 2
	}
	for i < len(args) {
		switch {
		case eq(args[i], "setname") && i+1 < len(args):
			c.name = string(args[i+1])
			i += 2
		case eq(args[i], "auth") && i+2 < len(args):
			// No ACLs: accept any credentials, like a Redis without requirepass.
			i += 3
		default:
			c.w.Error(errSyntax)
			return
		}
	}
	role := "master"
	if c.srv.ReadOnly() {
		role = "replica"
	}
	mode := "standalone"
	if c.srv.router != nil {
		mode = "cluster"
	}
	c.w.ArrayHeader(14)
	c.w.BulkString("server")
	c.w.BulkString("dcache")
	c.w.BulkString("version")
	c.w.BulkString(RedisCompatVersion)
	c.w.BulkString("proto")
	c.w.Int(2)
	c.w.BulkString("id")
	c.w.Int(c.id)
	c.w.BulkString("mode")
	c.w.BulkString(mode)
	c.w.BulkString("role")
	c.w.BulkString(role)
	c.w.BulkString("modules")
	c.w.ArrayHeader(0)
}

func cmdSelect(c *Conn, args [][]byte) {
	if string(args[1]) != "0" {
		c.w.Error("ERR DB index is out of range")
		return
	}
	c.w.OK()
}

func cmdClient(c *Conn, args [][]byte) {
	switch {
	case eq(args[1], "setname") && len(args) == 3:
		if bytes.ContainsAny(args[2], " \n\r") {
			c.w.Error("ERR Client names cannot contain spaces, newlines or special characters.")
			return
		}
		c.name = string(args[2])
		c.w.OK()
	case eq(args[1], "getname") && len(args) == 2:
		if c.name == "" {
			c.w.Null()
			return
		}
		c.w.BulkString(c.name)
	case eq(args[1], "id") && len(args) == 2:
		c.w.Int(c.id)
	case eq(args[1], "setinfo") && len(args) == 4:
		c.w.OK()
	case eq(args[1], "info") && len(args) == 2:
		c.w.BulkString(c.describe() + "\n")
	case eq(args[1], "list"):
		c.srv.mu.Lock()
		var b strings.Builder
		for cc := range c.srv.conns {
			b.WriteString(cc.describe())
			b.WriteByte('\n')
		}
		c.srv.mu.Unlock()
		c.w.BulkString(b.String())
	default:
		c.w.Error("ERR unknown subcommand or wrong number of arguments for 'client' command")
	}
}

func (c *Conn) describe() string {
	return "id=" + strconv.FormatInt(c.id, 10) +
		" addr=" + c.nc.RemoteAddr().String() +
		" name=" + c.name +
		" age=" + strconv.Itoa(int(time.Since(c.created).Seconds())) +
		" cmd=" + c.lastCmd
}

// cmdCommand answers COMMAND COUNT / DOCS / INFO well enough for redis-cli
// and client libraries that probe the server at connect time.
func cmdCommand(c *Conn, args [][]byte) {
	if len(args) >= 2 && eq(args[1], "count") {
		c.w.Int(int64(len(c.srv.commands)))
		return
	}
	if len(args) >= 2 && eq(args[1], "docs") {
		c.w.ArrayHeader(0)
		return
	}
	var cmds []*Command
	if len(args) >= 3 && eq(args[1], "info") {
		for _, n := range args[2:] {
			cmds = append(cmds, c.srv.lookup(n))
		}
	} else {
		for _, cmd := range c.srv.commands {
			cmds = append(cmds, cmd)
		}
	}
	c.w.ArrayHeader(len(cmds))
	for _, cmd := range cmds {
		if cmd == nil {
			c.w.NullArray()
			continue
		}
		c.w.ArrayHeader(6)
		c.w.BulkString(cmd.Name)
		c.w.Int(int64(cmd.Arity))
		flag := "readonly"
		if cmd.Write {
			flag = "write"
		}
		c.w.ArrayHeader(1)
		c.w.SimpleString(flag)
		c.w.Int(int64(cmd.FirstKey))
		c.w.Int(int64(cmd.LastKey))
		c.w.Int(int64(cmd.Step))
	}
}

// ---- server commands ----

func cmdDBSize(c *Conn, _ [][]byte) { c.w.Int(int64(c.srv.store.Len())) }

func cmdFlush(c *Conn, args [][]byte) {
	if len(args) > 2 || (len(args) == 2 && !eq(args[1], "sync") && !eq(args[1], "async")) {
		c.w.Error(errSyntax)
		return
	}
	c.srv.store.Flush()
	c.w.OK()
}

func cmdTime(c *Conn, _ [][]byte) {
	now := time.Now()
	c.w.ArrayHeader(2)
	c.w.BulkString(strconv.FormatInt(now.Unix(), 10))
	c.w.BulkString(strconv.FormatInt(int64(now.Nanosecond()/1000), 10))
}

// cmdConfig supports CONFIG GET for the parameters dcache has; tools such
// as redis-benchmark probe "save" and "appendonly" and accept an empty
// answer.
func cmdConfig(c *Conn, args [][]byte) {
	switch {
	case eq(args[1], "get") && len(args) >= 3:
		st := c.srv.store.Stats()
		params := map[string]string{
			"maxmemory":        strconv.FormatInt(st.MaxMemory, 10),
			"maxmemory-policy": st.Policy.String(),
			"save":             "",
			"appendonly":       "no",
			"databases":        "1",
			"cluster-enabled":  map[bool]string{true: "yes", false: "no"}[c.srv.router != nil],
		}
		var out []string
		for _, pat := range args[2:] {
			for k, v := range params {
				if matchParam(pat, k) {
					out = append(out, k, v)
				}
			}
		}
		c.w.ArrayHeader(len(out))
		for _, s := range out {
			c.w.BulkString(s)
		}
	case eq(args[1], "resetstat"):
		c.w.OK()
	default:
		c.w.Error("ERR CONFIG subcommand not supported (dcache supports CONFIG GET)")
	}
}

func matchParam(pattern []byte, name string) bool {
	p := strings.ToLower(string(pattern))
	if p == "*" {
		return true
	}
	if strings.HasSuffix(p, "*") {
		return strings.HasPrefix(name, strings.TrimSuffix(p, "*"))
	}
	return p == name
}

func cmdKeys(c *Conn, args [][]byte) {
	keys := c.srv.store.Keys(args[1])
	c.w.ArrayHeader(len(keys))
	for _, k := range keys {
		c.w.BulkString(k)
	}
}

func cmdScan(c *Conn, args [][]byte) {
	cursor, err := strconv.ParseUint(string(args[1]), 10, 64)
	if err != nil {
		c.w.Error("ERR invalid cursor")
		return
	}
	var pattern []byte
	count := 10
	for i := 2; i < len(args); i += 2 {
		if i+1 >= len(args) {
			c.w.Error(errSyntax)
			return
		}
		switch {
		case eq(args[i], "match"):
			pattern = args[i+1]
		case eq(args[i], "count"):
			n, err := strconv.Atoi(string(args[i+1]))
			if err != nil || n < 1 {
				c.w.Error(errSyntax)
				return
			}
			count = n
		case eq(args[i], "type"):
			if !eq(args[i+1], "string") {
				pattern = []byte{0} // dcache only stores strings: match nothing
			}
		default:
			c.w.Error(errSyntax)
			return
		}
	}
	next, keys := c.srv.store.Scan(cursor, pattern, count)
	c.w.ArrayHeader(2)
	c.w.BulkString(strconv.FormatUint(next, 10))
	c.w.ArrayHeader(len(keys))
	for _, k := range keys {
		c.w.BulkString(k)
	}
}

// ---- key commands ----

func cmdType(c *Conn, args [][]byte) {
	if c.srv.store.Exists(string(args[1])) == 1 {
		c.w.SimpleString("string")
		return
	}
	c.w.SimpleString("none")
}

func toKeys(args [][]byte) []string {
	keys := make([]string, len(args))
	for i, a := range args {
		keys[i] = string(a)
	}
	return keys
}

func cmdDel(c *Conn, args [][]byte) {
	c.w.Int(int64(c.srv.store.Delete(toKeys(args[1:])...)))
}

func cmdExists(c *Conn, args [][]byte) {
	c.w.Int(int64(c.srv.store.Exists(toKeys(args[1:])...)))
}

func parseExpireCond(args [][]byte) (store.ExpireCond, bool) {
	cond := store.ExpireAlways
	for _, a := range args {
		var next store.ExpireCond
		switch {
		case eq(a, "nx"):
			next = store.ExpireNX
		case eq(a, "xx"):
			next = store.ExpireXX
		case eq(a, "gt"):
			next = store.ExpireGT
		case eq(a, "lt"):
			next = store.ExpireLT
		default:
			return 0, false
		}
		if cond != store.ExpireAlways && cond != next {
			return 0, false
		}
		cond = next
	}
	return cond, true
}

func expireCmd(unit time.Duration, absolute bool) func(*Conn, [][]byte) {
	return func(c *Conn, args [][]byte) {
		n, err := strconv.ParseInt(string(args[2]), 10, 64)
		if err != nil {
			c.w.Error(errNotInt)
			return
		}
		cond, ok := parseExpireCond(args[3:])
		if !ok {
			c.w.Error("ERR NX and XX, GT or LT options at the same time are not compatible")
			return
		}
		mult := int64(unit / time.Millisecond)
		if n > math.MaxInt64/mult || n < math.MinInt64/mult {
			c.w.Error("ERR invalid expire time in '" + strings.ToLower(string(args[0])) + "' command")
			return
		}
		at := n * mult
		if !absolute {
			now := c.srv.store.Now()
			if at > math.MaxInt64-now {
				c.w.Error("ERR invalid expire time in '" + strings.ToLower(string(args[0])) + "' command")
				return
			}
			at += now
		}
		if c.srv.store.ExpireAt(string(args[1]), at, cond) {
			c.w.Int(1)
		} else {
			c.w.Int(0)
		}
	}
}

func ttlCmd(millis, absolute bool) func(*Conn, [][]byte) {
	return func(c *Conn, args [][]byte) {
		var v int64
		if absolute {
			v = c.srv.store.ExpireTime(string(args[1]))
		} else {
			v = c.srv.store.PTTL(string(args[1]))
		}
		if v >= 0 && !millis {
			if absolute {
				v /= 1000
			} else {
				v = (v + 500) / 1000 // Redis rounds TTL to the nearest second
			}
		}
		c.w.Int(v)
	}
}

func cmdPersist(c *Conn, args [][]byte) {
	if c.srv.store.Persist(string(args[1])) {
		c.w.Int(1)
	} else {
		c.w.Int(0)
	}
}

// ---- string commands ----

func cmdGet(c *Conn, args [][]byte) {
	v, ok := c.srv.store.Get(string(args[1]))
	if !ok {
		c.w.Null()
		return
	}
	c.w.Bulk(v)
}

// parseExpiry parses a positive EX/PX/EXAT/PXAT argument into absolute ms.
func parseExpiry(s *store.Store, opt, arg []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(arg), 10, 64)
	if err != nil || n <= 0 {
		return 0, false
	}
	switch {
	case eq(opt, "ex"):
		if n > math.MaxInt64/1000-s.Now() {
			return 0, false
		}
		return s.Now() + n*1000, true
	case eq(opt, "px"):
		if n > math.MaxInt64-s.Now() {
			return 0, false
		}
		return s.Now() + n, true
	case eq(opt, "exat"):
		if n > math.MaxInt64/1000 {
			return 0, false
		}
		return n * 1000, true
	case eq(opt, "pxat"):
		return n, true
	}
	return 0, false
}

func cmdSet(c *Conn, args [][]byte) {
	var opt store.SetOptions
	withGet := false
	haveExpiry := false
	for i := 3; i < len(args); i++ {
		a := args[i]
		switch {
		case eq(a, "nx") && !opt.XX:
			opt.NX = true
		case eq(a, "xx") && !opt.NX:
			opt.XX = true
		case eq(a, "get"):
			withGet = true
		case eq(a, "keepttl") && !haveExpiry:
			opt.KeepTTL = true
		case (eq(a, "ex") || eq(a, "px") || eq(a, "exat") || eq(a, "pxat")) && !haveExpiry && !opt.KeepTTL && i+1 < len(args):
			at, ok := parseExpiry(c.srv.store, a, args[i+1])
			if !ok {
				c.w.Error("ERR invalid expire time in 'set' command")
				return
			}
			opt.ExpireAt = at
			haveExpiry = true
			i++
		default:
			c.w.Error(errSyntax)
			return
		}
	}
	res, err := c.srv.store.Set(string(args[1]), args[2], opt)
	if err != nil {
		writeStoreErr(c, err)
		return
	}
	switch {
	case withGet && res.HadOld:
		c.w.Bulk(res.Old)
	case withGet:
		c.w.Null()
	case res.Written:
		c.w.OK()
	default:
		c.w.Null()
	}
}

func cmdSetNX(c *Conn, args [][]byte) {
	res, err := c.srv.store.Set(string(args[1]), args[2], store.SetOptions{NX: true})
	if err != nil {
		writeStoreErr(c, err)
		return
	}
	if res.Written {
		c.w.Int(1)
	} else {
		c.w.Int(0)
	}
}

func setexCmd(unit time.Duration) func(*Conn, [][]byte) {
	opt := "ex"
	if unit == time.Millisecond {
		opt = "px"
	}
	return func(c *Conn, args [][]byte) {
		at, ok := parseExpiry(c.srv.store, []byte(opt), args[2])
		if !ok {
			c.w.Error("ERR invalid expire time in '" + strings.ToLower(string(args[0])) + "' command")
			return
		}
		if _, err := c.srv.store.Set(string(args[1]), args[3], store.SetOptions{ExpireAt: at}); err != nil {
			writeStoreErr(c, err)
			return
		}
		c.w.OK()
	}
}

func cmdGetSet(c *Conn, args [][]byte) {
	res, err := c.srv.store.Set(string(args[1]), args[2], store.SetOptions{})
	if err != nil {
		writeStoreErr(c, err)
		return
	}
	if !res.HadOld {
		c.w.Null()
		return
	}
	c.w.Bulk(res.Old)
}

func cmdGetDel(c *Conn, args [][]byte) {
	v, ok := c.srv.store.GetDel(string(args[1]))
	if !ok {
		c.w.Null()
		return
	}
	c.w.Bulk(v)
}

func cmdGetEx(c *Conn, args [][]byte) {
	key := string(args[1])
	st := c.srv.store
	var at int64
	persist := false
	switch {
	case len(args) == 2:
	case len(args) == 3 && eq(args[2], "persist"):
		persist = true
	case len(args) == 4:
		var ok bool
		if at, ok = parseExpiry(st, args[2], args[3]); !ok {
			if eq(args[2], "ex") || eq(args[2], "px") || eq(args[2], "exat") || eq(args[2], "pxat") {
				c.w.Error("ERR invalid expire time in 'getex' command")
			} else {
				c.w.Error(errSyntax)
			}
			return
		}
	default:
		c.w.Error(errSyntax)
		return
	}
	v, ok := st.Get(key)
	if !ok {
		c.w.Null()
		return
	}
	switch {
	case persist:
		st.Persist(key)
	case at != 0:
		st.ExpireAt(key, at, store.ExpireAlways)
	}
	c.w.Bulk(v)
}

func cmdMGet(c *Conn, args [][]byte) {
	c.w.ArrayHeader(len(args) - 1)
	for _, k := range args[1:] {
		if v, ok := c.srv.store.Get(string(k)); ok {
			c.w.Bulk(v)
		} else {
			c.w.Null()
		}
	}
}

func cmdMSet(c *Conn, args [][]byte) {
	if len(args)%2 != 1 {
		c.w.Error("ERR wrong number of arguments for 'mset' command")
		return
	}
	for i := 1; i < len(args); i += 2 {
		if _, err := c.srv.store.Set(string(args[i]), args[i+1], store.SetOptions{}); err != nil {
			writeStoreErr(c, err)
			return
		}
	}
	c.w.OK()
}

func cmdMSetNX(c *Conn, args [][]byte) {
	if len(args)%2 != 1 {
		c.w.Error("ERR wrong number of arguments for 'msetnx' command")
		return
	}
	keys := make([]string, 0, len(args)/2)
	for i := 1; i < len(args); i += 2 {
		keys = append(keys, string(args[i]))
	}
	// Not atomic against a concurrent writer of the same keys (dcache has no
	// cross-shard transactions); documented in the README.
	if c.srv.store.Exists(keys...) > 0 {
		c.w.Int(0)
		return
	}
	for i := 1; i < len(args); i += 2 {
		if _, err := c.srv.store.Set(string(args[i]), args[i+1], store.SetOptions{}); err != nil {
			writeStoreErr(c, err)
			return
		}
	}
	c.w.Int(1)
}

func incrCmd(sign int64, withArg bool) func(*Conn, [][]byte) {
	return func(c *Conn, args [][]byte) {
		delta := sign
		if withArg {
			n, err := strconv.ParseInt(string(args[2]), 10, 64)
			if err != nil {
				c.w.Error(errNotInt)
				return
			}
			if sign < 0 {
				if n == math.MinInt64 {
					c.w.Error("ERR decrement would overflow")
					return
				}
				n = -n
			}
			delta = n
		}
		v, err := c.srv.store.IncrBy(string(args[1]), delta)
		if err != nil {
			writeStoreErr(c, err)
			return
		}
		c.w.Int(v)
	}
}

func cmdAppend(c *Conn, args [][]byte) {
	n, err := c.srv.store.Append(string(args[1]), args[2])
	if err != nil {
		writeStoreErr(c, err)
		return
	}
	c.w.Int(int64(n))
}

func cmdStrlen(c *Conn, args [][]byte) {
	v, _ := c.srv.store.Get(string(args[1]))
	c.w.Int(int64(len(v)))
}

// cmdCluster implements the CLUSTER subcommands that make sense for a
// consistent-hash cluster. Membership subcommands are added by the
// cluster package via Register.
func cmdCluster(c *Conn, args [][]byte) {
	switch {
	case eq(args[1], "keyslot") && len(args) == 3:
		c.w.Int(int64(ring.Slot(args[2])))
	default:
		if h := c.srv.lookup([]byte("dcache.cluster")); h != nil {
			h.Handler(c, args)
			return
		}
		c.w.Error("ERR This instance has cluster support disabled")
	}
}
