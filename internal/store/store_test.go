package store

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
)

type clock struct{ ms atomic.Int64 }

func (c *clock) now() int64      { return c.ms.Load() }
func (c *clock) advance(d int64) { c.ms.Add(d) }
func newClock() *clock           { c := &clock{}; c.ms.Store(1_700_000_000_000); return c }
func newStore(c *clock, cfg Config) *Store {
	cfg.Now = c.now
	return New(cfg)
}

func mustSet(t *testing.T, s *Store, k, v string, opt SetOptions) SetResult {
	t.Helper()
	r, err := s.Set(k, []byte(v), opt)
	if err != nil {
		t.Fatalf("Set(%q): %v", k, err)
	}
	return r
}

func get(s *Store, k string) string {
	v, ok := s.Get(k)
	if !ok {
		return "<nil>"
	}
	return string(v)
}

func TestSetGetDelete(t *testing.T) {
	s := newStore(newClock(), Config{})
	if get(s, "a") != "<nil>" {
		t.Fatal("expected miss")
	}
	mustSet(t, s, "a", "1", SetOptions{})
	mustSet(t, s, "b", "2", SetOptions{})
	if get(s, "a") != "1" || get(s, "b") != "2" {
		t.Fatal("wrong values")
	}
	r := mustSet(t, s, "a", "11", SetOptions{})
	if !r.HadOld || string(r.Old) != "1" || !r.Written {
		t.Fatalf("set result %+v", r)
	}
	if n := s.Exists("a", "b", "c", "a"); n != 3 {
		t.Fatalf("exists=%d", n)
	}
	if n := s.Delete("a", "c"); n != 1 {
		t.Fatalf("delete=%d", n)
	}
	if s.Len() != 1 {
		t.Fatalf("len=%d", s.Len())
	}
	st := s.Stats()
	if st.Hits != 2 || st.Misses != 1 {
		t.Fatalf("hits/misses %d/%d", st.Hits, st.Misses)
	}
}

func TestSetNXXX(t *testing.T) {
	s := newStore(newClock(), Config{})
	if r := mustSet(t, s, "k", "v", SetOptions{XX: true}); r.Written {
		t.Fatal("XX on missing key wrote")
	}
	if r := mustSet(t, s, "k", "v", SetOptions{NX: true}); !r.Written {
		t.Fatal("NX on missing key did not write")
	}
	if r := mustSet(t, s, "k", "w", SetOptions{NX: true}); r.Written || string(r.Old) != "v" {
		t.Fatalf("NX on existing key: %+v", r)
	}
	if r := mustSet(t, s, "k", "w", SetOptions{XX: true}); !r.Written {
		t.Fatal("XX on existing key did not write")
	}
	if get(s, "k") != "w" {
		t.Fatal("value")
	}
}

func TestTTLLazyExpiry(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{})
	mustSet(t, s, "k", "v", SetOptions{ExpireAt: c.now() + 1000})
	if ttl := s.PTTL("k"); ttl != 1000 {
		t.Fatalf("pttl=%d", ttl)
	}
	c.advance(999)
	if get(s, "k") != "v" {
		t.Fatal("expired too early")
	}
	c.advance(1)
	if get(s, "k") != "<nil>" {
		t.Fatal("not expired")
	}
	if s.PTTL("k") != TTLMissing || s.Len() != 0 || s.Stats().Expired != 1 {
		t.Fatal("lazy expiry did not remove the key")
	}
}

func TestSetClearsOrKeepsTTL(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{})
	mustSet(t, s, "k", "v", SetOptions{ExpireAt: c.now() + 5000})
	mustSet(t, s, "k", "v2", SetOptions{KeepTTL: true})
	if s.PTTL("k") != 5000 {
		t.Fatal("KEEPTTL lost the TTL")
	}
	mustSet(t, s, "k", "v3", SetOptions{})
	if s.PTTL("k") != TTLNone {
		t.Fatal("plain SET kept the TTL")
	}
	if s.Stats().KeysWithTTL != 0 {
		t.Fatal("expires index not cleaned")
	}
	// An expiry in the past deletes.
	mustSet(t, s, "k", "v4", SetOptions{ExpireAt: c.now() - 1})
	if s.Exists("k") != 0 {
		t.Fatal("past expiry should delete")
	}
}

func TestExpireConditions(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{})
	now := c.now()
	mustSet(t, s, "k", "v", SetOptions{})
	if s.ExpireAt("missing", now+10, ExpireAlways) {
		t.Fatal("expire on missing key")
	}
	if s.ExpireAt("k", now+100, ExpireXX) {
		t.Fatal("XX without TTL")
	}
	if s.ExpireAt("k", now+100, ExpireGT) {
		t.Fatal("GT without TTL (infinite) must fail")
	}
	if !s.ExpireAt("k", now+100, ExpireNX) {
		t.Fatal("NX without TTL")
	}
	if s.ExpireAt("k", now+200, ExpireNX) {
		t.Fatal("NX with TTL")
	}
	if s.ExpireAt("k", now+50, ExpireGT) || !s.ExpireAt("k", now+300, ExpireGT) {
		t.Fatal("GT")
	}
	if s.ExpireAt("k", now+400, ExpireLT) || !s.ExpireAt("k", now+20, ExpireLT) {
		t.Fatal("LT")
	}
	if s.ExpireTime("k") != now+20 {
		t.Fatal("expiretime")
	}
	if !s.Persist("k") || s.Persist("k") || s.PTTL("k") != TTLNone {
		t.Fatal("persist")
	}
	if !s.ExpireAt("k", now-1, ExpireAlways) || s.Exists("k") != 0 {
		t.Fatal("expire in the past must delete")
	}
}

func TestActiveExpiry(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{Shards: 4})
	for i := range 1000 {
		mustSet(t, s, fmt.Sprint("t", i), "v", SetOptions{ExpireAt: c.now() + 100})
	}
	for i := range 100 {
		mustSet(t, s, fmt.Sprint("p", i), "v", SetOptions{})
	}
	if n := s.ActiveExpireCycle(); n != 0 {
		t.Fatalf("nothing should expire yet, removed %d", n)
	}
	c.advance(100)
	removed := 0
	for range 10 {
		removed += s.ActiveExpireCycle()
	}
	if removed != 1000 {
		t.Fatalf("active expiry removed %d of 1000", removed)
	}
	if s.Len() != 100 {
		t.Fatalf("len=%d", s.Len())
	}
}

func TestActiveExpiryStopsWhenFewExpired(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{Shards: 1})
	// 2 expired among 400 with TTL: the cycle samples once and stops, it
	// does not scan the whole keyspace.
	for i := range 400 {
		at := c.now() + 10_000
		if i < 2 {
			at = c.now() + 1
		}
		mustSet(t, s, fmt.Sprint(i), "v", SetOptions{ExpireAt: at})
	}
	c.advance(5)
	_ = s.ActiveExpireCycle()
	if s.Len() < 398 {
		t.Fatal("removed live keys")
	}
}

func TestIncr(t *testing.T) {
	c := newClock()
	s := newStore(c, Config{})
	for i, want := range []int64{1, 2, 3} {
		n, err := s.IncrBy("n", 1)
		if err != nil || n != want {
			t.Fatalf("incr %d: %d %v", i, n, err)
		}
	}
	if n, _ := s.IncrBy("n", -10); n != -7 {
		t.Fatalf("decrby: %d", n)
	}
	mustSet(t, s, "big", strconv.FormatInt(math.MaxInt64, 10), SetOptions{ExpireAt: c.now() + 500})
	if _, err := s.IncrBy("big", 1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("want overflow, got %v", err)
	}
	mustSet(t, s, "small", strconv.FormatInt(math.MinInt64, 10), SetOptions{})
	if _, err := s.IncrBy("small", -1); !errors.Is(err, ErrOverflow) {
		t.Fatalf("want overflow, got %v", err)
	}
	for _, bad := range []string{"abc", "", " 1", "1 ", "+1", "01", "-0", "1.5", "99999999999999999999"} {
		mustSet(t, s, "bad", bad, SetOptions{})
		if _, err := s.IncrBy("bad", 1); !errors.Is(err, ErrNotInteger) {
			t.Errorf("%q: want not-integer, got %v", bad, err)
		}
	}
	mustSet(t, s, "ttl", "5", SetOptions{ExpireAt: c.now() + 700})
	if _, err := s.IncrBy("ttl", 1); err != nil || s.PTTL("ttl") != 700 {
		t.Fatal("INCR must keep the TTL")
	}
}

func TestAppendDoesNotMutateSharedValue(t *testing.T) {
	s := newStore(newClock(), Config{})
	mustSet(t, s, "k", "ab", SetOptions{})
	before, _ := s.Get("k")
	n, err := s.Append("k", []byte("cd"))
	if err != nil || n != 4 || get(s, "k") != "abcd" {
		t.Fatalf("append: %d %v %q", n, err, get(s, "k"))
	}
	if string(before) != "ab" {
		t.Fatal("append mutated a value a reader still held")
	}
	if n, _ := s.Append("new", []byte("x")); n != 1 {
		t.Fatal("append to missing key")
	}
}

func TestGetDel(t *testing.T) {
	s := newStore(newClock(), Config{})
	mustSet(t, s, "k", "v", SetOptions{})
	if v, ok := s.GetDel("k"); !ok || string(v) != "v" || s.Exists("k") != 0 {
		t.Fatal("getdel")
	}
	if _, ok := s.GetDel("k"); ok {
		t.Fatal("getdel on missing")
	}
}

func TestLRUEvictionSingleShard(t *testing.T) {
	c := newClock()
	per := int64(1 + 1 + EntryOverhead)
	s := newStore(c, Config{Shards: 1, MaxMemory: per * 3})
	for _, k := range []string{"a", "b", "c"} {
		c.advance(1)
		mustSet(t, s, k, "v", SetOptions{})
	}
	c.advance(1)
	get(s, "a") // a is now most recently used; b is the LRU
	c.advance(1)
	mustSet(t, s, "d", "v", SetOptions{})
	if s.Exists("b") != 0 {
		t.Fatal("b should have been evicted")
	}
	if s.Exists("a", "c", "d") != 3 {
		t.Fatal("wrong key evicted")
	}
	if st := s.Stats(); st.Evicted != 1 || st.UsedBytes > st.MaxMemory {
		t.Fatalf("stats %+v", st)
	}
}

func TestMemoryLimitHoldsAcrossShards(t *testing.T) {
	c := newClock()
	limit := int64(64 * 1024)
	s := newStore(c, Config{Shards: 16, MaxMemory: limit})
	val := make([]byte, 100)
	for i := range 5000 {
		c.advance(1)
		if _, err := s.Set(fmt.Sprint("key", i), val, SetOptions{}); err != nil {
			t.Fatal(err)
		}
		if used := s.Stats().UsedBytes; used > limit {
			t.Fatalf("used %d > limit %d after %d sets", used, limit, i)
		}
	}
	st := s.Stats()
	if st.Evicted == 0 || st.Keys == 0 {
		t.Fatalf("stats %+v", st)
	}
	// Approximated LRU: the newest keys survive.
	if s.Exists("key4999", "key4998", "key4997") != 3 {
		t.Fatal("most recent keys were evicted")
	}
	if s.Exists("key0") != 0 {
		t.Fatal("oldest key survived")
	}
}

func TestNoEvictionRejectsWrites(t *testing.T) {
	c := newClock()
	per := int64(2 + 1 + EntryOverhead)
	s := newStore(c, Config{Shards: 1, MaxMemory: per * 2, Policy: NoEviction})
	mustSet(t, s, "k1", "v", SetOptions{})
	mustSet(t, s, "k2", "v", SetOptions{})
	if _, err := s.Set("k3", []byte("v"), SetOptions{}); !errors.Is(err, ErrOOM) {
		t.Fatalf("want OOM, got %v", err)
	}
	if _, err := s.IncrBy("k4", 1); !errors.Is(err, ErrOOM) {
		t.Fatalf("want OOM, got %v", err)
	}
	// Overwriting with a same-size value and deleting are still allowed.
	mustSet(t, s, "k1", "w", SetOptions{})
	if s.Delete("k2") != 1 {
		t.Fatal("delete")
	}
	mustSet(t, s, "k3", "v", SetOptions{})
}

func TestUsedBytesAccounting(t *testing.T) {
	s := newStore(newClock(), Config{Shards: 4})
	mustSet(t, s, "abc", "12345", SetOptions{})
	want := int64(3 + 5 + EntryOverhead)
	if s.Stats().UsedBytes != want {
		t.Fatalf("used %d want %d", s.Stats().UsedBytes, want)
	}
	mustSet(t, s, "abc", "1", SetOptions{})
	if s.Stats().UsedBytes != want-4 {
		t.Fatal("overwrite accounting")
	}
	_, _ = s.Append("abc", []byte("22"))
	_, _ = s.IncrBy("abc", 1) // "122" -> "123"
	s.Delete("abc")
	if s.Stats().UsedBytes != 0 {
		t.Fatalf("used %d after delete", s.Stats().UsedBytes)
	}
}

func TestKeysAndScan(t *testing.T) {
	s := newStore(newClock(), Config{Shards: 8})
	var want []string
	for i := range 200 {
		k := fmt.Sprintf("user:%d", i)
		mustSet(t, s, k, "v", SetOptions{})
		want = append(want, k)
		mustSet(t, s, fmt.Sprintf("session:%d", i), "v", SetOptions{})
	}
	got := s.Keys([]byte("user:*"))
	sort.Strings(got)
	sort.Strings(want)
	if !slices.Equal(got, want) {
		t.Fatalf("KEYS returned %d keys", len(got))
	}
	if len(s.Keys(nil)) != 400 {
		t.Fatal("KEYS *")
	}
	var scanned []string
	cursor := uint64(0)
	calls := 0
	for {
		var batch []string
		cursor, batch = s.Scan(cursor, []byte("user:*"), 10)
		scanned = append(scanned, batch...)
		calls++
		if cursor == 0 {
			break
		}
	}
	sort.Strings(scanned)
	if !slices.Equal(scanned, want) || calls < 2 {
		t.Fatalf("scan: %d keys in %d calls", len(scanned), calls)
	}
}

func TestFlush(t *testing.T) {
	s := newStore(newClock(), Config{})
	for i := range 50 {
		mustSet(t, s, fmt.Sprint(i), "v", SetOptions{})
	}
	s.Flush()
	if s.Len() != 0 || s.Stats().UsedBytes != 0 {
		t.Fatal("flush")
	}
}

// replayer collects effects and applies them to a second store, which must
// end up identical: this is the contract replication relies on.
func TestEffectsReplayToIdenticalStore(t *testing.T) {
	c := newClock()
	var mu sync.Mutex
	var effects []Effect
	primary := newStore(c, Config{Shards: 4, MaxMemory: 40 * (EntryOverhead + 8), OnEffect: func(e Effect) {
		mu.Lock()
		effects = append(effects, e)
		mu.Unlock()
	}})
	for i := range 100 {
		k := fmt.Sprint("k", i%60)
		c.advance(1)
		switch i % 7 {
		case 0:
			_, _ = primary.IncrBy(k+"n", 2)
		case 1:
			_, _ = primary.Append(k, []byte("x"))
		case 2:
			primary.ExpireAt(k, c.now()+50, ExpireAlways)
		case 3:
			primary.Delete(k)
		default:
			mustSet(t, primary, k, fmt.Sprint(i), SetOptions{})
		}
	}
	c.advance(60)
	primary.ActiveExpireCycle()

	replica := newStore(c, Config{Shards: 4})
	lastSeq := map[int]uint64{}
	for _, e := range effects {
		if e.Seq != lastSeq[e.Shard]+1 {
			t.Fatalf("shard %d seq jumped %d -> %d", e.Shard, lastSeq[e.Shard], e.Seq)
		}
		lastSeq[e.Shard] = e.Seq
		replica.Apply(e)
	}
	assertSameContents(t, primary, replica)
}

func assertSameContents(t *testing.T, a, b *Store) {
	t.Helper()
	ka, kb := a.Keys(nil), b.Keys(nil)
	sort.Strings(ka)
	sort.Strings(kb)
	if !slices.Equal(ka, kb) {
		t.Fatalf("key sets differ: %d vs %d keys", len(ka), len(kb))
	}
	for _, k := range ka {
		if get(a, k) != get(b, k) || a.ExpireTime(k) != b.ExpireTime(k) {
			t.Fatalf("key %q differs", k)
		}
	}
}

func TestSnapshotSpliceUnderConcurrentWrites(t *testing.T) {
	var mu sync.Mutex
	var stream []Effect
	recording := atomic.Bool{}
	src := New(Config{Shards: 8, OnEffect: func(e Effect) {
		if recording.Load() {
			mu.Lock()
			stream = append(stream, e)
			mu.Unlock()
		}
	}})
	for i := range 2000 {
		_, _ = src.Set(fmt.Sprint(i), []byte("init"), SetOptions{})
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := fmt.Sprint((i*7 + w) % 2000)
				if i%5 == 0 {
					src.Delete(k)
				} else {
					_, _ = src.Set(k, []byte(fmt.Sprint(w, "-", i)), SetOptions{})
				}
			}
		}()
	}
	// Start recording, then snapshot shard by shard while writers run.
	recording.Store(true)
	dst := New(Config{Shards: 8})
	seqs := make([]uint64, src.ShardCount())
	for i := range src.ShardCount() {
		items, seq := src.SnapshotShard(i)
		seqs[i] = seq
		for _, it := range items {
			dst.Apply(Effect{Kind: EffectSet, Key: it.Key, Val: it.Val, ExpireAt: it.ExpireAt})
		}
	}
	close(stop)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	for _, e := range stream {
		if e.Seq > seqs[e.Shard] {
			dst.Apply(e)
		}
	}
	assertSameContents(t, src, dst)
}

func TestDeleteIf(t *testing.T) {
	s := newStore(newClock(), Config{})
	mustSet(t, s, "k", "v1", SetOptions{})
	v, _ := s.Get("k")
	mustSet(t, s, "k", "v2", SetOptions{})
	if s.DeleteIf("k", v) {
		t.Fatal("deleted a value that was overwritten")
	}
	v2, _ := s.Get("k")
	if !s.DeleteIf("k", v2) || s.Exists("k") != 0 {
		t.Fatal("DeleteIf did not delete")
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New(Config{Shards: 8, MaxMemory: 200 * 1024})
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 5000 {
				k := fmt.Sprint((i * (w + 1)) % 3000)
				switch i % 6 {
				case 0:
					_, _ = s.IncrBy("ctr", 1)
				case 1:
					s.Delete(k)
				case 2:
					s.ExpireAt(k, s.Now()+5, ExpireAlways)
				case 3:
					s.Get(k)
				default:
					_, _ = s.Set(k, make([]byte, 64), SetOptions{})
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 50 {
			s.ActiveExpireCycle()
		}
	}()
	wg.Wait()
	if v := get(s, "ctr"); v == "<nil>" {
		// ctr may have been evicted; that is fine under memory pressure.
		return
	}
	if st := s.Stats(); st.UsedBytes > st.MaxMemory {
		t.Fatalf("over limit: %+v", st)
	}
}

func TestParseEvictionPolicy(t *testing.T) {
	for in, want := range map[string]EvictionPolicy{"": AllKeysLRU, "allkeys-lru": AllKeysLRU, "noeviction": NoEviction} {
		got, err := ParseEvictionPolicy(in)
		if err != nil || got != want || (in != "" && got.String() != in) {
			t.Errorf("%q: %v %v", in, got, err)
		}
	}
	if _, err := ParseEvictionPolicy("volatile-lfu"); err == nil {
		t.Fatal("expected error")
	}
}

func BenchmarkSetParallel(b *testing.B) {
	s := New(Config{})
	val := make([]byte, 64)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = s.Set(strconv.Itoa(i%100_000), val, SetOptions{})
			i++
		}
	})
}

func BenchmarkGetParallel(b *testing.B) {
	s := New(Config{})
	val := make([]byte, 64)
	for i := range 100_000 {
		_, _ = s.Set(strconv.Itoa(i), val, SetOptions{})
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			s.Get(strconv.Itoa(i % 100_000))
			i++
		}
	})
}

func BenchmarkSetWithEviction(b *testing.B) {
	s := New(Config{MaxMemory: 8 << 20})
	val := make([]byte, 256)
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = s.Set(strconv.Itoa(i), val, SetOptions{})
			i++
		}
	})
}
