package cache

import (
	"hash/fnv"
	"sync"
	"time"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/eviction"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type l1Entry[K comparable, V any] struct {
	expiry     time.Time
	value      V
	key        K
	encodedKey string
	tti        time.Duration
	cost       int64
	negative   bool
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
	maxCost      int64
	cost         int64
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

	perShardEntries := 0
	if cfg.MaxEntries > 0 {
		perShardEntries = max(cfg.MaxEntries/shardCount, 1)
	}
	perShardCost := int64(0)
	if cfg.MaxCost > 0 {
		perShardCost = max(cfg.MaxCost/int64(shardCount), 1)
	}

	shards := make([]*l1Shard[K, V], shardCount)
	for i := range shardCount {
		var pol EvictionPolicy[K]
		if customPolicy != nil {
			pol = customPolicy
		} else {
			var err Error
			pol, err = eviction.New[K](cfg.Policy, cfg.CustomPolicy, perShardEntries, clock)
			if err != nil {
				return nil, err
			}
		}
		shards[i] = &l1Shard[K, V]{
			policy:       pol,
			entries:      make(map[K]*l1Entry[K, V], perShardEntries),
			encodedIndex: make(map[string]K, perShardEntries),
			maxEntries:   perShardEntries,
			maxCost:      perShardCost,
		}
	}
	return &shardedL1[K, V]{shards: shards}, nil
}

func (l *shardedL1[K, V]) shardFor(encodedKey string) *l1Shard[K, V] {
	if len(l.shards) == 1 {
		return l.shards[0]
	}
	h := fnv.New32a()
	//nolint:errcheck // fnv.Hash.Write never returns an error
	_, _ = h.Write([]byte(encodedKey))
	return l.shards[int(h.Sum32())%len(l.shards)]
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
) []l1EvictedItem[K] {
	sh := l.shardFor(entry.encodedKey)
	sh.mu.Lock()
	defer sh.mu.Unlock()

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
		sh.cost -= prev.cost
		sh.cost += entry.cost
		sh.entries[entry.key] = entry
		sh.encodedIndex[entry.encodedKey] = entry.key
		sh.policy.OnUpdate(entry.key, entry.cost, entry.expiry)
	} else {
		sh.entries[entry.key] = entry
		sh.encodedIndex[entry.encodedKey] = entry.key
		sh.cost += entry.cost
		sh.policy.OnAdd(entry.key, entry.cost, entry.expiry)
	}

	return sh.evictToBoundsLocked(now)
}

func (sh *l1Shard[K, V]) evictToBoundsLocked(now time.Time) []l1EvictedItem[K] {
	var evicted []l1EvictedItem[K]
	for (sh.maxEntries > 0 && len(sh.entries) > sh.maxEntries) ||
		(sh.maxCost > 0 && sh.cost > sh.maxCost) {
		victimKey, ok := sh.policy.Evict()
		if !ok {
			break
		}
		victim := sh.entries[victimKey]
		delete(sh.entries, victimKey)
		delete(sh.encodedIndex, victim.encodedKey)
		sh.cost -= victim.cost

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
	sh.cost -= e.cost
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
		sh.cost = 0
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
	for _, sh := range l.shards {
		sh.mu.Lock()
		entries += int64(len(sh.entries))
		cost += sh.cost
		sh.mu.Unlock()
	}
	return entries, cost
}
