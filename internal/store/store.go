// Package store is dcache's in-memory keyspace: a sharded hash map of
// string values with per-shard LRU lists, a global memory limit with
// approximated-LRU eviction, and TTL expiry that is both lazy (checked on
// access) and active (a background sampler, like Redis' activeExpireCycle).
//
// Every mutation, including evictions and expirations, is reported as an
// Effect through an optional hook while the shard lock is held. Effects
// carry the full resulting state of a key ("k is now v, expiring at t" or
// "k is gone"), which makes them idempotent and lets the replication layer
// stream them to replicas in exactly the order they were applied.
package store

import (
	"errors"
	"hash/maphash"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/glob"
)

// Errors returned by store operations. Their text matches Redis so the
// server can send them to clients unchanged.
var (
	ErrNotInteger = errors.New("ERR value is not an integer or out of range")
	ErrOverflow   = errors.New("ERR increment or decrement would overflow")
	ErrOOM        = errors.New("OOM command not allowed when used memory > 'maxmemory'")
)

// EvictionPolicy decides what happens when used memory exceeds the limit.
type EvictionPolicy int

const (
	// AllKeysLRU evicts the least recently used keys (approximated across
	// shards by sampling, like Redis' maxmemory-samples).
	AllKeysLRU EvictionPolicy = iota
	// NoEviction rejects writes that would grow memory past the limit.
	NoEviction
)

// ParseEvictionPolicy accepts the Redis spelling of a policy.
func ParseEvictionPolicy(s string) (EvictionPolicy, error) {
	switch s {
	case "allkeys-lru", "":
		return AllKeysLRU, nil
	case "noeviction":
		return NoEviction, nil
	}
	return 0, errors.New("unknown eviction policy " + strconv.Quote(s) + " (want allkeys-lru or noeviction)")
}

func (p EvictionPolicy) String() string {
	if p == NoEviction {
		return "noeviction"
	}
	return "allkeys-lru"
}

// EntryOverhead approximates the bytes a key costs beyond its key and value
// bytes: the entry struct, map slot and LRU pointers. It is added to every
// entry's size so a cache of many tiny keys still respects maxmemory.
const EntryOverhead = 96

// Config configures a Store.
type Config struct {
	Shards         int            // number of lock shards, rounded up to a power of two (default 64)
	MaxMemory      int64          // byte limit for keys+values+overhead; 0 means unlimited
	Policy         EvictionPolicy // what to do above MaxMemory
	EvictSamples   int            // shards sampled per eviction (default 5)
	Now            func() int64   // clock in Unix milliseconds (default time.Now)
	OnEffect       func(Effect)   // called under the shard lock for every mutation
	ExpireInterval time.Duration  // active expiry period (default 100ms)
}

// Store is safe for concurrent use.
type Store struct {
	shards    []*shard
	mask      uint64
	seed      maphash.Seed
	maxMemory int64
	policy    EvictionPolicy
	samples   int
	now       func() int64
	onEffect  func(Effect)
	interval  time.Duration

	used      atomic.Int64
	hits      atomic.Uint64
	misses    atomic.Uint64
	evicted   atomic.Uint64
	expired   atomic.Uint64
	noEvict   atomic.Bool // replicas ignore maxmemory and mirror their primary
	evictLock sync.Mutex  // serialises evictors so they don't over-evict together
}

type entry struct {
	key        string
	val        []byte
	expireAt   int64 // Unix ms, 0 = no TTL
	atime      int64 // last access, Unix ms (for cross-shard LRU sampling)
	prev, next *entry
}

func (e *entry) size() int64 { return int64(len(e.key) + len(e.val) + EntryOverhead) }

type shard struct {
	mu      sync.Mutex
	items   map[string]*entry
	expires map[string]*entry // subset of items that have a TTL
	head    *entry            // most recently used
	tail    *entry            // least recently used
	seq     uint64            // effects emitted by this shard
	bytes   int64
}

// New creates a store. Call Run to start active expiry.
func New(cfg Config) *Store {
	n := cfg.Shards
	if n <= 0 {
		n = 64
	}
	p := 1
	for p < n {
		p <<= 1
	}
	s := &Store{
		shards:    make([]*shard, p),
		mask:      uint64(p - 1),
		seed:      maphash.MakeSeed(),
		maxMemory: cfg.MaxMemory,
		policy:    cfg.Policy,
		samples:   cfg.EvictSamples,
		now:       cfg.Now,
		onEffect:  cfg.OnEffect,
		interval:  cfg.ExpireInterval,
	}
	if s.samples <= 0 {
		s.samples = 5
	}
	if s.now == nil {
		s.now = func() int64 { return time.Now().UnixMilli() }
	}
	if s.interval <= 0 {
		s.interval = 100 * time.Millisecond
	}
	for i := range s.shards {
		s.shards[i] = &shard{items: map[string]*entry{}, expires: map[string]*entry{}}
	}
	return s
}

// Now returns the store's clock in Unix milliseconds.
func (s *Store) Now() int64 { return s.now() }

func (s *Store) shardIndex(key string) int {
	return int(maphash.String(s.seed, key) & s.mask)
}

func (s *Store) shardFor(key string) (*shard, int) {
	i := s.shardIndex(key)
	return s.shards[i], i
}

// ---- LRU list helpers (caller holds sh.mu) ----

func (sh *shard) pushFront(e *entry) {
	e.prev = nil
	e.next = sh.head
	if sh.head != nil {
		sh.head.prev = e
	}
	sh.head = e
	if sh.tail == nil {
		sh.tail = e
	}
}

func (sh *shard) unlink(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		sh.head = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		sh.tail = e.prev
	}
	e.prev, e.next = nil, nil
}

func (sh *shard) touch(e *entry, now int64) {
	e.atime = now
	if sh.head == e {
		return
	}
	sh.unlink(e)
	sh.pushFront(e)
}

// ---- mutation primitives (caller holds sh.mu) ----

func (s *Store) emit(sh *shard, idx int, e Effect) {
	sh.seq++
	if s.onEffect == nil {
		return
	}
	e.Shard = idx
	e.Seq = sh.seq
	s.onEffect(e)
}

func (s *Store) removeLocked(sh *shard, idx int, e *entry, reason DelReason) {
	sh.unlink(e)
	delete(sh.items, e.key)
	if e.expireAt != 0 {
		delete(sh.expires, e.key)
	}
	sz := e.size()
	sh.bytes -= sz
	s.used.Add(-sz)
	switch reason {
	case ReasonExpired:
		s.expired.Add(1)
	case ReasonEvicted:
		s.evicted.Add(1)
	}
	s.emit(sh, idx, Effect{Kind: EffectDel, Key: e.key, Reason: reason})
}

// putLocked stores key=val with the given absolute expiry, reusing the
// existing entry when there is one.
func (s *Store) putLocked(sh *shard, idx int, key string, val []byte, expireAt int64, now int64) {
	e := sh.items[key]
	if e == nil {
		e = &entry{key: key}
		sh.items[key] = e
		sh.pushFront(e)
	} else {
		sz := e.size()
		sh.bytes -= sz
		s.used.Add(-sz)
		sh.touch(e, now)
	}
	e.val = val
	e.atime = now
	if (e.expireAt != 0) != (expireAt != 0) {
		if expireAt != 0 {
			sh.expires[key] = e
		} else {
			delete(sh.expires, key)
		}
	}
	e.expireAt = expireAt
	sz := e.size()
	sh.bytes += sz
	s.used.Add(sz)
	s.emit(sh, idx, Effect{Kind: EffectSet, Key: key, Val: val, ExpireAt: expireAt})
}

// liveLocked returns the entry for key, lazily expiring it if its TTL has
// passed.
func (s *Store) liveLocked(sh *shard, idx int, key string, now int64) *entry {
	e := sh.items[key]
	if e == nil {
		return nil
	}
	if e.expireAt != 0 && e.expireAt <= now {
		s.removeLocked(sh, idx, e, ReasonExpired)
		return nil
	}
	return e
}

// checkMemory enforces the noeviction policy before a write that grows the
// keyspace by delta bytes.
func (s *Store) checkMemory(delta int64) error {
	if s.maxMemory > 0 && s.policy == NoEviction && delta > 0 && s.used.Load()+delta > s.maxMemory {
		return ErrOOM
	}
	return nil
}

// ---- public API ----

// Get returns the value of key. The returned slice is shared with the
// store and must not be modified.
func (s *Store) Get(key string) ([]byte, bool) {
	sh, idx := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	e := s.liveLocked(sh, idx, key, now)
	if e == nil {
		sh.mu.Unlock()
		s.misses.Add(1)
		return nil, false
	}
	sh.touch(e, now)
	v := e.val
	sh.mu.Unlock()
	s.hits.Add(1)
	return v, true
}

// SetOptions mirrors the options of the Redis SET command.
type SetOptions struct {
	ExpireAt int64 // absolute expiry in Unix ms; 0 = no TTL (unless KeepTTL)
	KeepTTL  bool  // retain the existing key's TTL
	NX       bool  // only set if the key does not exist
	XX       bool  // only set if the key exists
}

// SetResult reports what SET did.
type SetResult struct {
	Written bool   // false when NX/XX prevented the write
	Old     []byte // previous value (for SET ... GET)
	HadOld  bool
}

// Set stores val under key. val is retained by the store and must not be
// modified afterwards.
func (s *Store) Set(key string, val []byte, opt SetOptions) (SetResult, error) {
	sh, idx := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	e := s.liveLocked(sh, idx, key, now)
	var res SetResult
	if e != nil {
		res.Old, res.HadOld = e.val, true
	}
	if (opt.NX && e != nil) || (opt.XX && e == nil) {
		sh.mu.Unlock()
		return res, nil
	}
	delta := int64(len(key) + len(val) + EntryOverhead)
	if e != nil {
		delta -= e.size()
	}
	if err := s.checkMemory(delta); err != nil {
		sh.mu.Unlock()
		return SetResult{}, err
	}
	expireAt := opt.ExpireAt
	if opt.KeepTTL && e != nil {
		expireAt = e.expireAt
	}
	if expireAt != 0 && expireAt <= now {
		// Setting an already-expired key is a delete (Redis does the same).
		if e != nil {
			s.removeLocked(sh, idx, e, ReasonExplicit)
		}
		sh.mu.Unlock()
		res.Written = true
		return res, nil
	}
	s.putLocked(sh, idx, key, val, expireAt, now)
	sh.mu.Unlock()
	res.Written = true
	s.maybeEvict()
	return res, nil
}

// Delete removes keys and returns how many existed.
func (s *Store) Delete(keys ...string) int {
	n := 0
	now := s.now()
	for _, k := range keys {
		sh, idx := s.shardFor(k)
		sh.mu.Lock()
		if e := s.liveLocked(sh, idx, k, now); e != nil {
			s.removeLocked(sh, idx, e, ReasonExplicit)
			n++
		}
		sh.mu.Unlock()
	}
	return n
}

// GetDel returns the value of key and deletes it.
func (s *Store) GetDel(key string) ([]byte, bool) {
	sh, idx := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, idx, key, s.now())
	if e == nil {
		s.misses.Add(1)
		return nil, false
	}
	s.hits.Add(1)
	v := e.val
	s.removeLocked(sh, idx, e, ReasonExplicit)
	return v, true
}

// Exists counts how many of keys exist (a key named twice counts twice).
func (s *Store) Exists(keys ...string) int {
	n := 0
	now := s.now()
	for _, k := range keys {
		sh, idx := s.shardFor(k)
		sh.mu.Lock()
		if s.liveLocked(sh, idx, k, now) != nil {
			n++
		}
		sh.mu.Unlock()
	}
	return n
}

// ExpireCond is the NX/XX/GT/LT flag of EXPIRE.
type ExpireCond int

// Conditions accepted by ExpireAt.
const (
	ExpireAlways ExpireCond = iota
	ExpireNX                // only if the key has no TTL
	ExpireXX                // only if the key has a TTL
	ExpireGT                // only if the new expiry is later (no TTL counts as infinite)
	ExpireLT                // only if the new expiry is sooner
)

// ExpireAt sets an absolute expiry (Unix ms) on key. A time in the past
// deletes the key. It reports whether the TTL was set.
func (s *Store) ExpireAt(key string, at int64, cond ExpireCond) bool {
	sh, idx := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, idx, key, now)
	if e == nil {
		return false
	}
	switch cond {
	case ExpireNX:
		if e.expireAt != 0 {
			return false
		}
	case ExpireXX:
		if e.expireAt == 0 {
			return false
		}
	case ExpireGT:
		if e.expireAt == 0 || at <= e.expireAt {
			return false
		}
	case ExpireLT:
		if e.expireAt != 0 && at >= e.expireAt {
			return false
		}
	}
	if at <= now {
		s.removeLocked(sh, idx, e, ReasonExplicit)
		return true
	}
	if e.expireAt == 0 {
		sh.expires[key] = e
	}
	e.expireAt = at
	s.emit(sh, idx, Effect{Kind: EffectSet, Key: key, Val: e.val, ExpireAt: at})
	return true
}

// Persist removes the TTL of key and reports whether there was one.
func (s *Store) Persist(key string) bool {
	sh, idx := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, idx, key, s.now())
	if e == nil || e.expireAt == 0 {
		return false
	}
	delete(sh.expires, key)
	e.expireAt = 0
	s.emit(sh, idx, Effect{Kind: EffectSet, Key: key, Val: e.val})
	return true
}

// TTL states returned in place of a duration, as in Redis.
const (
	TTLMissing = -2 // key does not exist
	TTLNone    = -1 // key exists without a TTL
)

// PTTL returns the remaining time to live of key in milliseconds, or
// TTLMissing / TTLNone.
func (s *Store) PTTL(key string) int64 {
	at := s.ExpireTime(key)
	if at < 0 {
		return at
	}
	left := at - s.now()
	if left < 0 {
		left = 0
	}
	return left
}

// ExpireTime returns the absolute expiry of key in Unix ms, or TTLMissing
// / TTLNone.
func (s *Store) ExpireTime(key string) int64 {
	sh, idx := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := s.liveLocked(sh, idx, key, s.now())
	if e == nil {
		return TTLMissing
	}
	if e.expireAt == 0 {
		return TTLNone
	}
	return e.expireAt
}

// IncrBy adds delta to the integer stored at key (a missing key counts as
// 0) and returns the new value. The key's TTL is kept.
func (s *Store) IncrBy(key string, delta int64) (int64, error) {
	sh, idx := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	e := s.liveLocked(sh, idx, key, now)
	var cur, expireAt int64
	if e != nil {
		n, err := parseInt(e.val)
		if err != nil {
			sh.mu.Unlock()
			return 0, err
		}
		cur, expireAt = n, e.expireAt
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		sh.mu.Unlock()
		return 0, ErrOverflow
	}
	cur += delta
	val := strconv.AppendInt(nil, cur, 10)
	if e == nil {
		if err := s.checkMemory(int64(len(key) + len(val) + EntryOverhead)); err != nil {
			sh.mu.Unlock()
			return 0, err
		}
	}
	s.putLocked(sh, idx, key, val, expireAt, now)
	sh.mu.Unlock()
	s.maybeEvict()
	return cur, nil
}

// parseInt accepts exactly what Redis' string2ll accepts: an optional minus
// sign and digits, no leading zeros, no spaces, no plus sign.
func parseInt(b []byte) (int64, error) {
	if len(b) == 0 || len(b) > 20 {
		return 0, ErrNotInteger
	}
	if len(b) > 1 && b[0] == '0' || (len(b) > 1 && b[0] == '-' && b[1] == '0') || b[0] == '+' {
		return 0, ErrNotInteger
	}
	n, err := strconv.ParseInt(string(b), 10, 64)
	if err != nil {
		return 0, ErrNotInteger
	}
	return n, nil
}

// ParseInt exposes the strict integer parser for command arguments.
func ParseInt(b []byte) (int64, error) { return parseInt(b) }

// Append appends val to the string at key and returns the new length.
func (s *Store) Append(key string, val []byte) (int, error) {
	sh, idx := s.shardFor(key)
	now := s.now()
	sh.mu.Lock()
	e := s.liveLocked(sh, idx, key, now)
	var old []byte
	var expireAt int64
	if e != nil {
		old, expireAt = e.val, e.expireAt
	}
	if err := s.checkMemory(int64(len(val))); err != nil {
		sh.mu.Unlock()
		return 0, err
	}
	// Values are shared with readers and replicas, so never append in place.
	nv := make([]byte, 0, len(old)+len(val))
	nv = append(append(nv, old...), val...)
	s.putLocked(sh, idx, key, nv, expireAt, now)
	sh.mu.Unlock()
	s.maybeEvict()
	return len(nv), nil
}

// Len returns the number of keys, including expired keys not yet reaped.
func (s *Store) Len() int {
	n := 0
	for _, sh := range s.shards {
		sh.mu.Lock()
		n += len(sh.items)
		sh.mu.Unlock()
	}
	return n
}

// Flush deletes every key.
func (s *Store) Flush() {
	for idx, sh := range s.shards {
		sh.mu.Lock()
		for e := sh.head; e != nil; {
			next := e.next
			s.removeLocked(sh, idx, e, ReasonExplicit)
			e = next
		}
		sh.mu.Unlock()
	}
}

// Keys returns every live key matching a glob pattern (nil matches all).
func (s *Store) Keys(pattern []byte) []string {
	var out []string
	for i := range s.shards {
		out = s.scanShard(i, pattern, out)
	}
	return out
}

// Scan returns the keys of one shard per call, so a full iteration (until
// the returned cursor is 0) sees every key that existed for its whole
// duration, the same guarantee Redis SCAN gives. count is a hint: shards
// are visited until at least count keys were collected.
func (s *Store) Scan(cursor uint64, pattern []byte, count int) (uint64, []string) {
	if count <= 0 {
		count = 10
	}
	var out []string
	i := cursor
	for i < uint64(len(s.shards)) {
		out = s.scanShard(int(i), pattern, out)
		i++
		if len(out) >= count {
			break
		}
	}
	if i >= uint64(len(s.shards)) {
		i = 0
	}
	return i, out
}

func (s *Store) scanShard(idx int, pattern []byte, out []string) []string {
	sh := s.shards[idx]
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	for k, e := range sh.items {
		if e.expireAt != 0 && e.expireAt <= now {
			continue
		}
		if pattern == nil || glob.Match(pattern, []byte(k)) {
			out = append(out, k)
		}
	}
	return out
}

// Item is a key with its value and absolute expiry, used for snapshots and
// migrations.
type Item struct {
	Key      string
	Val      []byte
	ExpireAt int64
}

// ShardCount returns the number of shards.
func (s *Store) ShardCount() int { return len(s.shards) }

// SnapshotShard copies the live items of one shard and returns them with
// the shard's effect sequence number at the moment of the copy. Every
// effect of that shard with Seq <= the returned seq is already reflected in
// the items, which is how replication splices a snapshot onto the stream.
func (s *Store) SnapshotShard(idx int) ([]Item, uint64) {
	sh := s.shards[idx]
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	items := make([]Item, 0, len(sh.items))
	for _, e := range sh.items {
		if e.expireAt != 0 && e.expireAt <= now {
			continue
		}
		items = append(items, Item{Key: e.key, Val: e.val, ExpireAt: e.expireAt})
	}
	return items, sh.seq
}

// Apply installs an effect produced by another store (a primary or a
// migrating node). Set effects whose expiry already passed are dropped.
func (s *Store) Apply(e Effect) {
	sh, idx := s.shardFor(e.Key)
	now := s.now()
	sh.mu.Lock()
	switch e.Kind {
	case EffectSet:
		if e.ExpireAt != 0 && e.ExpireAt <= now {
			if old := sh.items[e.Key]; old != nil {
				s.removeLocked(sh, idx, old, ReasonExpired)
			}
			break
		}
		s.putLocked(sh, idx, e.Key, e.Val, e.ExpireAt, now)
	case EffectDel:
		if old := sh.items[e.Key]; old != nil {
			s.removeLocked(sh, idx, old, ReasonExplicit)
		}
	}
	sh.mu.Unlock()
	if e.Kind == EffectSet {
		s.maybeEvict()
	}
}

// DeleteIf removes key only if it still holds exactly val, so a migration
// never deletes a value that was overwritten while it was in flight.
func (s *Store) DeleteIf(key string, val []byte) bool {
	sh, idx := s.shardFor(key)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e := sh.items[key]
	if e == nil || !sameBytes(e.val, val) {
		return false
	}
	s.removeLocked(sh, idx, e, ReasonMigrated)
	return true
}

// sameBytes reports whether a and b are the same stored value: values are
// immutable once stored, so identity of the backing array is enough, with
// a content comparison as fallback.
func sameBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 || &a[0] == &b[0] {
		return true
	}
	return string(a) == string(b)
}

// ---- eviction ----

// SetIgnoreMaxMemory turns eviction off (true) or back on. Replicas
// ignore maxmemory like Redis' replica-ignore-maxmemory: their primary
// decides what is evicted and streams the deletions, so both stay equal.
func (s *Store) SetIgnoreMaxMemory(ignore bool) {
	s.noEvict.Store(ignore)
	if !ignore {
		s.maybeEvict()
	}
}

func (s *Store) maybeEvict() {
	if s.maxMemory <= 0 || s.policy != AllKeysLRU || s.noEvict.Load() || s.used.Load() <= s.maxMemory {
		return
	}
	s.evictLock.Lock()
	defer s.evictLock.Unlock()
	for s.used.Load() > s.maxMemory {
		if !s.evictOne() {
			return
		}
	}
}

// evictOne samples the LRU tails of a few random shards and evicts the
// least recently used of them: an approximation of global LRU that keeps
// every lock shard-local.
func (s *Store) evictOne() bool {
	best, bestAtime := -1, int64(math.MaxInt64)
	n := len(s.shards)
	start := rand.IntN(n)
	tried := 0
	for i := 0; i < n && tried < s.samples; i++ {
		idx := (start + i) % n
		sh := s.shards[idx]
		sh.mu.Lock()
		if sh.tail != nil {
			tried++
			if sh.tail.atime < bestAtime {
				best, bestAtime = idx, sh.tail.atime
			}
		}
		sh.mu.Unlock()
	}
	if best < 0 {
		return false
	}
	sh := s.shards[best]
	sh.mu.Lock()
	if sh.tail != nil {
		s.removeLocked(sh, best, sh.tail, ReasonEvicted)
	}
	sh.mu.Unlock()
	return true
}

// ---- stats ----

// Stats is a point-in-time view of store counters.
type Stats struct {
	Keys        int
	KeysWithTTL int
	UsedBytes   int64
	MaxMemory   int64
	Hits        uint64
	Misses      uint64
	Evicted     uint64
	Expired     uint64
	Policy      EvictionPolicy
}

// Stats returns current counters.
func (s *Store) Stats() Stats {
	st := Stats{
		UsedBytes: s.used.Load(),
		MaxMemory: s.maxMemory,
		Hits:      s.hits.Load(),
		Misses:    s.misses.Load(),
		Evicted:   s.evicted.Load(),
		Expired:   s.expired.Load(),
		Policy:    s.policy,
	}
	for _, sh := range s.shards {
		sh.mu.Lock()
		st.Keys += len(sh.items)
		st.KeysWithTTL += len(sh.expires)
		sh.mu.Unlock()
	}
	return st
}
