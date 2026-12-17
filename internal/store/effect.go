package store

import (
	"context"
	"time"
)

// EffectKind says whether an effect sets or deletes a key.
type EffectKind uint8

// Effect kinds.
const (
	EffectSet EffectKind = iota + 1
	EffectDel
)

// DelReason records why a key disappeared.
type DelReason uint8

// Reasons for EffectDel.
const (
	ReasonExplicit DelReason = iota // DEL, overwrite with expired TTL, FLUSHALL
	ReasonExpired                   // TTL passed (lazy or active expiry)
	ReasonEvicted                   // removed to respect maxmemory
	ReasonMigrated                  // handed to its new owner during rebalancing
)

func (r DelReason) String() string {
	switch r {
	case ReasonExpired:
		return "expired"
	case ReasonEvicted:
		return "evicted"
	case ReasonMigrated:
		return "migrated"
	}
	return "explicit"
}

// Effect is the full resulting state of one key after a mutation.
type Effect struct {
	Kind     EffectKind
	Key      string
	Val      []byte // EffectSet only; shared, must not be modified
	ExpireAt int64  // EffectSet only; absolute Unix ms, 0 = no TTL
	Reason   DelReason
	Shard    int    // shard that produced the effect
	Seq      uint64 // per-shard sequence number, starting at 1
}

// Active expiry tuning, modelled on Redis' activeExpireCycle.
const (
	expireSampleSize  = 20 // keys with a TTL sampled per round
	expireRepeatRatio = 4  // repeat while more than 1/4 of a sample was expired
	expireMaxRounds   = 16 // per shard per cycle, bounds lock hold time
)

// Run performs active expiry every ExpireInterval until ctx is done.
func (s *Store) Run(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.ActiveExpireCycle()
		}
	}
}

// ActiveExpireCycle samples keys with a TTL in every shard and deletes the
// expired ones. While a sample shows many expired keys it keeps going, so
// memory held by keys nobody reads again is reclaimed quickly, without a
// full scan. It returns the number of keys removed.
func (s *Store) ActiveExpireCycle() int {
	removed := 0
	for idx, sh := range s.shards {
		for range expireMaxRounds {
			n, sampled := s.expireSample(sh, idx)
			removed += n
			if sampled < expireSampleSize || n*expireRepeatRatio <= sampled {
				break
			}
		}
	}
	return removed
}

func (s *Store) expireSample(sh *shard, idx int) (expired, sampled int) {
	now := s.now()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	// Go randomises map iteration order, which gives us a cheap sample.
	var victims []*entry
	for _, e := range sh.expires {
		if sampled == expireSampleSize {
			break
		}
		sampled++
		if e.expireAt <= now {
			victims = append(victims, e)
		}
	}
	for _, e := range victims {
		s.removeLocked(sh, idx, e, ReasonExpired)
	}
	return len(victims), sampled
}
