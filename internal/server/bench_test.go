package server

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/mananbatraa/distributed-cache/internal/clock"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

// BenchmarkPipelinedSetGet measures the whole request path (decode,
// dispatch, store, encode, flush) over loopback TCP with 16 pipelined
// commands per round trip, like redis-benchmark -P 16.
func BenchmarkPipelinedSetGet(b *testing.B) {
	t := &testing.T{}
	// Same clock as a production node: a cached millisecond clock.
	clk := clock.NewCoarse(clock.DefaultResolution)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go clk.Run(ctx)
	ts := startServer(t, Config{Store: store.New(store.Config{Now: clk.NowMilli})})
	nc, err := net.Dial("tcp", ts.addr)
	if err != nil {
		b.Fatal(err)
	}
	defer nc.Close()
	var req bytes.Buffer
	val := bytes.Repeat([]byte("v"), 64)
	for i := range 8 {
		key := fmt.Sprintf("key:%012d", i)
		fmt.Fprintf(&req, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(key), key, len(val), val)
		fmt.Fprintf(&req, "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(key), key)
	}
	// 8 x "+OK\r\n" and 8 x "$64\r\n<64 bytes>\r\n".
	replyLen := 8*5 + 8*(5+64+2)
	br := bufio.NewReaderSize(nc, 64*1024)
	reply := make([]byte, replyLen)
	b.ReportAllocs()
	b.SetBytes(int64(req.Len()))
	for b.Loop() {
		if _, err := nc.Write(req.Bytes()); err != nil {
			b.Fatal(err)
		}
		if _, err := io.ReadFull(br, reply); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/16, "ns/cmd")
}
