package server

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"
)

var infoSections = []string{"server", "clients", "memory", "stats", "replication", "cluster", "keyspace"}

func cmdInfo(c *Conn, args [][]byte) {
	want := map[string]bool{}
	for _, a := range args[1:] {
		want[strings.ToLower(string(a))] = true
	}
	all := len(want) == 0 || want["all"] || want["everything"] || want["default"]
	var b strings.Builder
	for _, sec := range infoSections {
		if !all && !want[sec] {
			continue
		}
		lines := c.srv.infoSection(sec)
		if len(lines) == 0 {
			continue
		}
		if b.Len() > 0 {
			b.WriteString("\r\n")
		}
		b.WriteString("# " + strings.ToUpper(sec[:1]) + sec[1:] + "\r\n")
		for _, l := range lines {
			b.WriteString(l + "\r\n")
		}
	}
	c.w.BulkString(b.String())
}

func (s *Server) infoSection(sec string) []string {
	st := s.store.Stats()
	var lines []string
	switch sec {
	case "server":
		lines = []string{
			"redis_version:" + RedisCompatVersion,
			"dcache_version:" + Version,
			"redis_mode:" + map[bool]string{true: "cluster", false: "standalone"}[s.router != nil],
			"os:" + runtime.GOOS + " " + runtime.GOARCH,
			"go_version:" + runtime.Version(),
			fmt.Sprintf("process_id:%d", os.Getpid()),
			"run_id:" + s.nodeID,
			fmt.Sprintf("uptime_in_seconds:%d", int(time.Since(s.started).Seconds())),
		}
	case "clients":
		lines = []string{
			fmt.Sprintf("connected_clients:%d", s.ClientCount()),
			fmt.Sprintf("maxclients:%d", s.maxClients),
		}
	case "memory":
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		lines = []string{
			fmt.Sprintf("used_memory:%d", st.UsedBytes),
			fmt.Sprintf("used_memory_human:%s", humanBytes(st.UsedBytes)),
			fmt.Sprintf("used_memory_heap:%d", ms.HeapAlloc),
			fmt.Sprintf("maxmemory:%d", st.MaxMemory),
			fmt.Sprintf("maxmemory_human:%s", humanBytes(st.MaxMemory)),
			"maxmemory_policy:" + st.Policy.String(),
		}
	case "stats":
		lines = []string{
			fmt.Sprintf("total_connections_received:%d", s.totalConns.Load()),
			fmt.Sprintf("total_commands_processed:%d", s.totalCmds.Load()),
			fmt.Sprintf("rejected_connections:%d", s.rejected.Load()),
			fmt.Sprintf("expired_keys:%d", st.Expired),
			fmt.Sprintf("evicted_keys:%d", st.Evicted),
			fmt.Sprintf("keyspace_hits:%d", st.Hits),
			fmt.Sprintf("keyspace_misses:%d", st.Misses),
		}
	case "replication":
		role := "master"
		if s.ReadOnly() {
			role = "slave"
		}
		lines = []string{"role:" + role}
	case "cluster":
		lines = []string{fmt.Sprintf("cluster_enabled:%d", map[bool]int{true: 1, false: 0}[s.router != nil])}
	case "keyspace":
		if st.Keys > 0 {
			lines = []string{fmt.Sprintf("db0:keys=%d,expires=%d,avg_ttl=0", st.Keys, st.KeysWithTTL)}
		}
	}
	if s.infoExtra != nil {
		lines = append(lines, s.infoExtra(sec)...)
	}
	return lines
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%dB", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f%c", float64(n)/float64(div), "KMGTPE"[exp])
}
