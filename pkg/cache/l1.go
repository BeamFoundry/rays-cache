package cache

import (
	"hash/fnv"
	"math"
	"math/bits"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/eviction"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type costCounter struct {
	hi uint64
	lo uint64
}

func (c *costCounter) add(v int64) {
	//nolint:gosec // G115: entry costs are validated >= 1 before accounting
	uv := uint64(v)
	var carry uint64
	c.lo, carry = bits.Add64(c.lo, uv, 0)
	c.hi += carry
}

func (c *costCounter) sub(v int64) {
	//nolint:gosec // G115: entry costs are validated >= 1 before accounting
	uv := uint64(v)
	var borrow uint64
	c.lo, borrow = bits.Sub64(c.lo, uv, 0)
	c.hi -= borrow
}

func (c *costCounter) addCounter(other costCounter) {
	var carry uint64
	c.lo, carry = bits.Add64(c.lo, other.lo, 0)
	c.hi += other.hi + carry
}

func (c costCounter) exceeds(limit int64) bool {
	//nolint:gosec // G115: limit is checked > 0 before calling exceeds
	return c.hi > 0 || c.lo > uint64(limit)
}

func (c costCounter) clampedInt64() int64 {
	if c.hi > 0 || c.lo > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(c.lo)
}

type l1Entry[K comparable, V any] struct {
	expiry      time.Time
	ttlDeadline time.Time
	value       V
	key         K
	encodedKey  string
	tti         time.Duration
	cost        int64
	negative    bool
}

type l1EvictedItem[K comparable] struct {
	key        K
	encodedKey string
	reason     InvalidationReason
}

type l1Shard[K comparable, V any] struct {
	policy       EvictionPolicy[K]
	entries      map[K]*l1Entry[K, V]
	encodedIndex map[string]K
	cost         costCounter
	maxCost      int64
	maxEntries   int
	mu           sync.Mutex
}

type shardedL1[K comparable, V any] struct {
	shards []*l1Shard[K, V]
}

func newShardedL1[K comparable, V any](
	cfg *CacheConfig,
	customPolicy EvictionPolicy[K],
	clock Clock,
) (*shardedL1[K, V], Error) {
	shardCount := max(cfg.Shards, 1)
	if customPolicy != nil {
		// A single injected policy instance cannot be shared unsafely across independent shards.
		shardCount = 1
	}
	if cfg.MaxEntries > 0 && shardCount > cfg.MaxEntries {
		shardCount = cfg.MaxEntries
	}
	if cfg.MaxCost > 0 && int64(shardCount) > cfg.MaxCost {
		shardCount = int(cfg.MaxCost)
	}

	baseEntries := cfg.MaxEntries / shardCount
	remEntries := cfg.MaxEntries % shardCount
	baseCost := cfg.MaxCost / int64(shardCount)
	remCost := cfg.MaxCost % int64(shardCount)

	shards := make([]*l1Shard[K, V], shardCount)
	for i := range shardCount {
		shardEntries := baseEntries
		if i < remEntries {
			shardEntries++
		}
		shardCost := baseCost
		if int64(i) < remCost {
			shardCost++
		}

		var pol EvictionPolicy[K]
		if customPolicy != nil {
			pol = customPolicy
		} else {
			var err Error
			pol, err = eviction.New[K](cfg.Policy, cfg.CustomPolicy, shardEntries, clock)
			if err != nil {
				return nil, err
			}
		}
		shards[i] = &l1Shard[K, V]{
			policy:       pol,
			entries:      make(map[K]*l1Entry[K, V], shardEntries),
			encodedIndex: make(map[string]K, shardEntries),
			maxEntries:   shardEntries,
			maxCost:      shardCost,
		}
	}
	return &shardedL1[K, V]{shards: shards}, nil
}

func hashEncodedKey(encodedKey string) uint32 {
	h := fnv.New32a()
	//nolint:errcheck // fnv.Hash.Write never returns an error
	_, _ = h.Write([]byte(encodedKey))
	return h.Sum32()
}

func (l *shardedL1[K, V]) shardFor(encodedKey string) *l1Shard[K, V] {
	if len(l.shards) == 1 {
		return l.shards[0]
	}
	return l.shards[int(hashEncodedKey(encodedKey))%len(l.shards)]
}

func (l *shardedL1[K, V]) get(key K, encodedKey string, now time.Time) (entry l1Entry[K, V], found, expired bool) {
	sh := l.shardFor(encodedKey)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.entries[key]
	if !ok {
		return entry, false, false
	}
	if !e.expiry.IsZero() && !now.Before(e.expiry) {
		sh.removeLocked(e)
		return *e, false, true
	}
	if e.tti > 0 {
		newExpiry := now.Add(e.tti)
		if !e.ttlDeadline.IsZero() && newExpiry.After(e.ttlDeadline) {
			newExpiry = e.ttlDeadline
		}
		e.expiry = newExpiry
		sh.policy.OnUpdate(key, e.cost, newExpiry)
	} else {
		sh.policy.OnAccess(key)
	}
	return *e, true, false
}

func (l *shardedL1[K, V]) set(
	entry *l1Entry[K, V],
	now time.Time,
	allow func() bool,
) []l1EvictedItem[K] {
	sh := l.shardFor(entry.encodedKey)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	if allow != nil && !allow() {
		return nil
	}

	if sh.maxCost > 0 && entry.cost > sh.maxCost {
		// Single item exceeds maximum shard cost budget; remove any previous value and skip caching.
		if prev, ok := sh.entries[entry.key]; ok {
			sh.removeLocked(prev)
		}
		return []l1EvictedItem[K]{{
			key:        entry.key,
			encodedKey: entry.encodedKey,
			reason:     InvalidationReasons.EVICTION,
		}}
	}

	if prev, ok := sh.entries[entry.key]; ok {
		sh.cost.sub(prev.cost)
		sh.cost.add(entry.cost)
		sh.entries[entry.key] = entry
		sh.encodedIndex[entry.encodedKey] = entry.key
		sh.policy.OnUpdate(entry.key, entry.cost, entry.expiry)
	} else {
		sh.entries[entry.key] = entry
		sh.encodedIndex[entry.encodedKey] = entry.key
		sh.cost.add(entry.cost)
		sh.policy.OnAdd(entry.key, entry.cost, entry.expiry)
	}

	return sh.evictToBoundsLocked(now)
}

func (sh *l1Shard[K, V]) evictToBoundsLocked(now time.Time) []l1EvictedItem[K] {
	var evicted []l1EvictedItem[K]
	for (sh.maxEntries > 0 && len(sh.entries) > sh.maxEntries) ||
		(sh.maxCost > 0 && sh.cost.exceeds(sh.maxCost)) {
		victimKey, ok := sh.policy.Evict()
		if !ok {
			break
		}
		victim := sh.entries[victimKey]
		delete(sh.entries, victimKey)
		delete(sh.encodedIndex, victim.encodedKey)
		sh.cost.sub(victim.cost)

		reason := InvalidationReasons.EVICTION
		if !victim.expiry.IsZero() && !now.Before(victim.expiry) {
			reason = InvalidationReasons.EXPIRED
		}
		evicted = append(evicted, l1EvictedItem[K]{
			key:        victim.key,
			encodedKey: victim.encodedKey,
			reason:     reason,
		})
	}
	return evicted
}

func (sh *l1Shard[K, V]) removeLocked(e *l1Entry[K, V]) {
	delete(sh.entries, e.key)
	delete(sh.encodedIndex, e.encodedKey)
	sh.cost.sub(e.cost)
	sh.policy.OnRemove(e.key)
}

func (l *shardedL1[K, V]) delete(key K, encodedKey string) bool {
	sh := l.shardFor(encodedKey)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	e, ok := sh.entries[key]
	if !ok {
		return false
	}
	sh.removeLocked(e)
	return true
}

func (l *shardedL1[K, V]) deleteByEncoded(encodedKey string) bool {
	sh := l.shardFor(encodedKey)
	sh.mu.Lock()
	defer sh.mu.Unlock()

	k, ok := sh.encodedIndex[encodedKey]
	if !ok {
		return false
	}
	sh.removeLocked(sh.entries[k])
	return true
}

func (l *shardedL1[K, V]) clear() {
	for _, sh := range l.shards {
		sh.mu.Lock()
		clear(sh.entries)
		clear(sh.encodedIndex)
		sh.cost = costCounter{}
		sh.policy.Clear()
		sh.mu.Unlock()
	}
}

func (l *shardedL1[K, V]) sweepExpired(now time.Time) []l1EvictedItem[K] {
	var expired []l1EvictedItem[K]
	for _, sh := range l.shards {
		sh.mu.Lock()
		for _, e := range sh.entries {
			if !e.expiry.IsZero() && !now.Before(e.expiry) {
				sh.removeLocked(e)
				expired = append(expired, l1EvictedItem[K]{
					key:        e.key,
					encodedKey: e.encodedKey,
					reason:     InvalidationReasons.EXPIRED,
				})
			}
		}
		sh.mu.Unlock()
	}
	return expired
}

func (l *shardedL1[K, V]) metrics() (entries, cost int64) {
	var totalCost costCounter
	for _, sh := range l.shards {
		sh.mu.Lock()
		entries += int64(len(sh.entries))
		totalCost.addCounter(sh.cost)
		sh.mu.Unlock()
	}
	return entries, totalCost.clampedInt64()
}
