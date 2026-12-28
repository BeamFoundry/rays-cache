package cache

import (
	"context"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BeamFoundry/rays-cache/pkg/codec"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	l2EnvelopePositive byte = 0x01
	l2EnvelopeNegative byte = 0x00
	defaultKeyPrefix        = "rays:cache"
	genSuffix               = ":__gen"
	fenceStripes            = 256
)

type atomicStats struct {
	l1Hits      atomic.Int64
	l1Misses    atomic.Int64
	l2Hits      atomic.Int64
	l2Misses    atomic.Int64
	loads       atomic.Int64
	loadErrors  atomic.Int64
	l2Errors    atomic.Int64
	sets        atomic.Int64
	deletes     atomic.Int64
	clears      atomic.Int64
	evictions   atomic.Int64
	expirations atomic.Int64
}

type fenceToken struct {
	clearSeq uint64
	keySeq   uint64
}

// TieredCache is the concrete [Cache] implementation supporting L1 eviction, optional L2 storage,
// singleflight load coalescing, negative caching, value cloning, event listeners, and remote invalidation.
type TieredCache[K comparable, V any] struct {
	l1              *shardedL1[K, V]
	flights         *flightGroup[string, V]
	wb              *writeBehindQueue
	l2              L2Store
	codec           Codec
	weigher         Weigher[K, V]
	copier          Copier[V]
	keyEncoder      KeyEncoder[K]
	clock           Clock
	invalidationBus InvalidationBus
	logger          Logging
	janitorStop     chan struct{}
	janitorDone     chan struct{}
	clearGate       chan struct{}
	genFetchedAt    time.Time
	name            string
	escapedName     string
	instanceID      string
	keyPrefix       string
	listeners       []CacheEventListener
	cfg             CacheConfig
	stats           atomicStats
	keyFence        [fenceStripes]atomic.Uint64
	clearFence      atomic.Uint64
	gen             uint64
	genEpoch        uint64
	fetchSeq        uint64
	installedSeq    uint64
	genMu           sync.RWMutex
	closeOnce       sync.Once
	closed          atomic.Bool
}

// NewCache builds a standalone [Cache] without requiring a [CacheManager].
func NewCache[K comparable, V any](name string, opts ...CacheOption[K, V]) (Cache[K, V], Error) {
	if name == "" {
		return nil, NewCacheError(CacheConfigErrorName, "cache name cannot be empty")
	}

	var o CacheOptions[K, V]
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	cfg := DefaultCacheConfig()
	if o.Config != nil {
		cfg = *o.Config
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	clk := o.Clock
	if clk == nil {
		clk = SystemClock{}
	}

	l1, err := newShardedL1[K, V](&cfg, o.Policy, clk)
	if err != nil {
		return nil, err
	}

	resolvedCodec := o.Codec
	if resolvedCodec == nil {
		//nolint:errcheck // Built-in codec.Resolve handles all CodecType/CompressionType enum variants without error
		resolvedCodec, _ = codec.Resolve(cfg.Codec, cfg.Compression)
	}

	enc := o.KeyEncoder
	if enc == nil {
		enc = DefaultKeyEncoder[K]{}
	}

	prefix := o.KeyPrefix
	if prefix == "" {
		prefix = defaultKeyPrefix
	}

	var l2Store L2Store
	if !o.DisableL2 {
		l2Store = o.L2Store
	}

	c := &TieredCache[K, V]{
		l1:              l1,
		flights:         newFlightGroup[string, V](),
		l2:              l2Store,
		codec:           resolvedCodec,
		weigher:         o.Weigher,
		copier:          o.Copier,
		keyEncoder:      enc,
		clock:           clk,
		invalidationBus: o.InvalidationBus,
		logger:          o.Logger,
		clearGate:       make(chan struct{}, 1),
		name:            name,
		escapedName:     escapeL2Segment(name),
		instanceID:      o.InstanceID,
		keyPrefix:       prefix,
		listeners:       append([]CacheEventListener(nil), o.Listeners...),
		cfg:             cfg,
	}

	if c.l2 != nil && cfg.WriteMode == WriteModes.WRITE_BEHIND {
		c.wb = newWriteBehindQueue(
			c.l2,
			clk,
			cfg.WriteBehind,
			func(ctx context.Context, key string, err Error) {
				c.recordL2Error(ctx, key, err)
			},
			func(ctx context.Context, flushedKeys []string) {
				c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.WRITE, flushedKeys)
			},
		)
	}

	if cfg.JanitorInterval > 0 {
		c.janitorStop = make(chan struct{})
		c.janitorDone = make(chan struct{})
		go c.runJanitor(cfg.JanitorInterval)
	}

	return c, nil
}

func (c *TieredCache[K, V]) Name() string { return c.name }

// HasL2 reports whether this cache is backed by a configured [L2Store].
func (c *TieredCache[K, V]) HasL2() bool { return c.l2 != nil }

func (c *TieredCache[K, V]) fenceStripe(encodedKey string) *atomic.Uint64 {
	return &c.keyFence[hashEncodedKey(encodedKey)&(fenceStripes-1)]
}

func (c *TieredCache[K, V]) captureFence(encodedKey string) fenceToken {
	return fenceToken{
		clearSeq: c.clearFence.Load(),
		keySeq:   c.fenceStripe(encodedKey).Load(),
	}
}

func (c *TieredCache[K, V]) fenceValid(encodedKey string, tok fenceToken) bool {
	return c.clearFence.Load() == tok.clearSeq && c.fenceStripe(encodedKey).Load() == tok.keySeq
}

func (c *TieredCache[K, V]) bumpKeyFence(encodedKeys ...string) {
	for _, ek := range encodedKeys {
		c.fenceStripe(ek).Add(1)
		c.flights.Forget(ek)
	}
}

func (c *TieredCache[K, V]) bumpClearFence() {
	c.clearFence.Add(1)
	c.flights.ForgetAll()
}

func (c *TieredCache[K, V]) Get(ctx context.Context, key K) (Optional[V], Error) {
	if c.closed.Load() {
		return OptionalEmpty[V](), NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	encodedKey, err := c.keyEncoder.EncodeKey(key)
	if err != nil {
		return OptionalEmpty[V](), err
	}

	val, found, err := c.getInternal(ctx, key, encodedKey)
	if err != nil {
		return OptionalEmpty[V](), err
	}
	if !found {
		return OptionalEmpty[V](), nil
	}
	return val, nil
}

func (c *TieredCache[K, V]) GetOrLoad(
	ctx context.Context,
	key K,
	loader func(context.Context) (Optional[V], Error),
	opts ...EntryOption,
) (Optional[V], Error) {
	if c.closed.Load() {
		return OptionalEmpty[V](), NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	if loader == nil {
		return OptionalEmpty[V](), NewCacheError(CacheErrorName, "loader cannot be nil", "cache", c.name)
	}
	encodedKey, err := c.keyEncoder.EncodeKey(key)
	if err != nil {
		return OptionalEmpty[V](), err
	}

	if val, found, getErr := c.getL1Only(ctx, key, encodedKey); getErr != nil {
		return OptionalEmpty[V](), getErr
	} else if found {
		return val, nil
	}

	entryOpts := ApplyEntryOptions(opts...)
	res, loadErr, _ := c.flights.Do(ctx, encodedKey, func(loadCtx context.Context) (Optional[V], Error) {
		if val, found := c.getL1Raw(loadCtx, key, encodedKey); found {
			return val, nil
		}

		fence := c.captureFence(encodedKey)
		if val, found, l2Err := c.getL2Raw(loadCtx, key, encodedKey, fence); l2Err != nil {
			return OptionalEmpty[V](), l2Err
		} else if found {
			return val, nil
		}

		c.stats.loads.Add(1)
		loaded, lErr := loader(loadCtx)
		if lErr != nil {
			c.stats.loadErrors.Add(1)
			return OptionalEmpty[V](), lErr
		}
		if loaded.IsEmpty() {
			if c.cfg.NegativeCache.Enabled && c.fenceValid(encodedKey, fence) {
				if negErr := c.storeNegative(loadCtx, key, encodedKey, entryOpts, fence); negErr != nil {
					return OptionalEmpty[V](), negErr
				}
			}
			return OptionalEmpty[V](), nil
		}
		v, _ := loaded.Get()
		if c.fenceValid(encodedKey, fence) {
			if setErr := c.setInternalFenced(loadCtx, key, encodedKey, v, entryOpts, &fence); setErr != nil {
				return OptionalEmpty[V](), setErr
			}
		}
		return OptionalOf(v), nil
	})
	if loadErr != nil || res.IsEmpty() {
		return res, loadErr
	}
	v, _ := res.Get()
	cloned, cloneErr := cloneValue(v, c.cfg.CloneMode, c.copier, c.codec)
	if cloneErr != nil {
		return OptionalEmpty[V](), cloneErr
	}
	return OptionalOf(cloned), nil
}

func (c *TieredCache[K, V]) Set(ctx context.Context, key K, value V, opts ...EntryOption) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	encodedKey, err := c.keyEncoder.EncodeKey(key)
	if err != nil {
		return err
	}
	return c.setInternalFenced(ctx, key, encodedKey, value, ApplyEntryOptions(opts...), nil)
}

func (c *TieredCache[K, V]) Delete(ctx context.Context, key K) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	encodedKey, err := c.keyEncoder.EncodeKey(key)
	if err != nil {
		return err
	}
	c.bumpKeyFence(encodedKey)
	c.l1.delete(key, encodedKey)
	return c.finishDelete(ctx, []string{encodedKey})
}

func (c *TieredCache[K, V]) DeleteEncoded(ctx context.Context, encodedKeys ...string) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	if len(encodedKeys) == 0 {
		return nil
	}
	c.bumpKeyFence(encodedKeys...)
	for _, ek := range encodedKeys {
		c.l1.deleteByEncoded(ek)
	}
	return c.finishDelete(ctx, encodedKeys)
}

func (c *TieredCache[K, V]) Clear(ctx context.Context) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	c.bumpClearFence()
	c.l1.clear()
	if c.wb != nil {
		if err := c.wb.CancelAll(ctx); err != nil {
			return err
		}
	}
	if c.l2 != nil {
		// Serialize concurrent Clear generation bumps with context-cancellable gate
		// so an older bump response cannot overwrite a newer generation.
		select {
		case c.clearGate <- struct{}{}:
		case <-ctx.Done():
			return NewCacheWrappedError(CacheErrorName, ctx.Err())
		}
		gen, err := c.l2.BumpGeneration(ctx, c.genKey())
		if err != nil {
			<-c.clearGate
			if handleErr := c.handleL2Error(ctx, "", err); handleErr != nil {
				return handleErr
			}
		} else {
			c.genMu.Lock()
			c.genEpoch++
			c.fetchSeq++
			c.installedSeq = c.fetchSeq
			c.gen = gen
			c.genFetchedAt = c.clock.Now()
			c.genMu.Unlock()
			<-c.clearGate
			// Fence and clear L1 again after L2 generation bump so readers that
			// fetched from the previous L2 generation cannot backfill stale data.
			c.bumpClearFence()
			c.l1.clear()
		}
	}
	c.stats.clears.Add(1)
	c.emitClear(ctx, CacheTiers.L1, InvalidationReasons.CLEAR)
	c.publishInvalidation(ctx, InvalidationActions.CLEAR, InvalidationReasons.CLEAR, nil)
	return nil
}

func (c *TieredCache[K, V]) GetMany(ctx context.Context, keys []K) (map[K]V, Error) {
	if c.closed.Load() {
		return nil, NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	result := make(map[K]V, len(keys))
	if len(keys) == 0 {
		return result, nil
	}

	now := c.clock.Now()
	var missedKeys []K
	var missedEncoded []string
	var fullKeys []string
	encodedToKey := make(map[string]K, len(keys))
	fullToEncoded := make(map[string]string, len(keys))
	fences := make(map[string]fenceToken, len(keys))

	for _, k := range keys {
		ek, err := c.keyEncoder.EncodeKey(k)
		if err != nil {
			return nil, err
		}
		entry, found, expired := c.l1.get(k, ek, now)
		if expired {
			c.stats.expirations.Add(1)
			c.emitEvict(ctx, ek, InvalidationReasons.EXPIRED)
			c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.EXPIRED, []string{ek})
		}
		if found {
			c.stats.l1Hits.Add(1)
			c.emitHit(ctx, ek, CacheTiers.L1)
			if !entry.negative {
				cloned, cloneErr := cloneValue(entry.value, c.cfg.CloneMode, c.copier, c.codec)
				if cloneErr != nil {
					return nil, cloneErr
				}
				result[k] = cloned
			}
			continue
		}
		c.stats.l1Misses.Add(1)
		c.emitMiss(ctx, ek, CacheTiers.L1)
		fences[ek] = c.captureFence(ek)
		missedKeys = append(missedKeys, k)
		missedEncoded = append(missedEncoded, ek)
		encodedToKey[ek] = k
	}

	if len(missedKeys) == 0 || c.l2 == nil {
		return result, nil
	}

	gen, err := c.currentGeneration(ctx)
	if err != nil {
		if handleErr := c.handleL2Error(ctx, "", err); handleErr != nil {
			return nil, handleErr
		}
		return result, nil
	}

	fullKeys = make([]string, len(missedEncoded))
	for i, ek := range missedEncoded {
		fk := c.formatL2Key(gen, ek)
		fullKeys[i] = fk
		fullToEncoded[fk] = ek
	}

	l2Entries, l2Err := c.l2.GetMany(ctx, fullKeys)
	if l2Err != nil {
		if handleErr := c.handleL2Error(ctx, "", l2Err); handleErr != nil {
			return nil, handleErr
		}
		return result, nil
	}

	for _, fk := range fullKeys {
		ek := fullToEncoded[fk]
		k := encodedToKey[ek]
		l2Entry, ok := l2Entries[fk]
		if !ok {
			c.stats.l2Misses.Add(1)
			c.emitMiss(ctx, ek, CacheTiers.L2)
			continue
		}
		c.stats.l2Hits.Add(1)
		c.emitHit(ctx, ek, CacheTiers.L2)

		val, negative, decErr := c.decodeL2Envelope(l2Entry.Value)
		if decErr != nil {
			if handleErr := c.handleL2Error(ctx, ek, decErr); handleErr != nil {
				return nil, handleErr
			}
			continue
		}
		fence := fences[ek]
		c.backfillL1(ctx, k, ek, val, negative, l2Entry, now, &fence)
		if !negative {
			cloned, cloneErr := cloneValue(val, c.cfg.CloneMode, c.copier, c.codec)
			if cloneErr != nil {
				return nil, cloneErr
			}
			result[k] = cloned
		}
	}

	return result, nil
}

func (c *TieredCache[K, V]) SetMany(ctx context.Context, entries map[K]V, opts ...EntryOption) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	if len(entries) == 0 {
		return nil
	}
	entryOpts := ApplyEntryOptions(opts...)
	now := c.clock.Now()
	type l2Item struct {
		fullKey    string
		encodedKey string
		raw        []byte
	}
	l2Items := make([]l2Item, 0, len(entries))
	l2Payload := make(map[string][]byte, len(entries))
	encodedKeys := make([]string, 0, len(entries))

	var gen uint64
	needL2 := c.l2 != nil && !entryOpts.SkipL2
	if needL2 {
		var genErr Error
		gen, genErr = c.currentGeneration(ctx)
		if genErr != nil {
			if handleErr := c.handleL2Error(ctx, "", genErr); handleErr != nil {
				return handleErr
			}
			needL2 = false
		}
	}

	for k, v := range entries {
		ek, err := c.keyEncoder.EncodeKey(k)
		if err != nil {
			return err
		}
		encodedKeys = append(encodedKeys, ek)
		storedVal, cloneErr := cloneValue(v, c.cfg.CloneMode, c.copier, c.codec)
		if cloneErr != nil {
			return cloneErr
		}
		if !entryOpts.SkipL1 && c.cfg.WriteMode != WriteModes.WRITE_AROUND {
			c.putL1(ctx, k, ek, storedVal, false, entryOpts, now, time.Time{}, nil)
		} else if c.cfg.WriteMode == WriteModes.WRITE_AROUND {
			c.l1.delete(k, ek)
		}
		if needL2 {
			raw, encErr := c.encodeL2Envelope(v, false)
			if encErr != nil {
				return encErr
			}
			fk := c.formatL2Key(gen, ek)
			l2Payload[fk] = raw
			l2Items = append(l2Items, l2Item{fullKey: fk, encodedKey: ek, raw: raw})
		}
		c.stats.sets.Add(1)
		c.emitSet(ctx, ek, CacheTiers.L1)
	}

	if needL2 && len(l2Payload) > 0 {
		l2TTL := c.effectiveL2TTL(entryOpts)
		if c.wb != nil {
			for _, item := range l2Items {
				c.wb.Enqueue(item.fullKey, item.encodedKey, item.raw, l2TTL, true)
			}
		} else if err := c.l2.SetMany(ctx, l2Payload, l2TTL); err != nil {
			if handleErr := c.handleL2Error(ctx, "", err); handleErr != nil {
				return handleErr
			}
		}
	}

	c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.WRITE, encodedKeys)
	return nil
}

func (c *TieredCache[K, V]) DeleteMany(ctx context.Context, keys []K) Error {
	if c.closed.Load() {
		return NewCacheError(CacheClosedErrorName, "cache is closed", "cache", c.name)
	}
	if len(keys) == 0 {
		return nil
	}
	encodedKeys := make([]string, len(keys))
	for i, k := range keys {
		ek, err := c.keyEncoder.EncodeKey(k)
		if err != nil {
			return err
		}
		encodedKeys[i] = ek
		c.bumpKeyFence(ek)
		c.l1.delete(k, ek)
	}
	return c.finishDelete(ctx, encodedKeys)
}

func (c *TieredCache[K, V]) ApplyRemoteInvalidation(ctx context.Context, event *InvalidationEvent) Error {
	if c.closed.Load() || event == nil || c.cfg.Invalidation.Mode == InvalidationModes.NONE {
		return nil
	}
	if event.InstanceID != "" && event.InstanceID == c.instanceID {
		return nil
	}
	if event.KeyPrefix != "" && event.KeyPrefix != c.keyPrefix {
		return nil
	}
	if event.CacheName != "" && event.CacheName != c.name {
		return nil
	}

	switch event.Action {
	case InvalidationActions.CLEAR:
		// Retire cached L2 generation BEFORE advancing the fence and clearing L1 so
		// no concurrent reader can capture the new fence with the old generation, and
		// local state is invalidated even if the write-behind wait is canceled.
		c.genMu.Lock()
		c.genEpoch++
		c.genFetchedAt = time.Time{}
		c.genMu.Unlock()
		c.bumpClearFence()
		c.l1.clear()
		if c.wb != nil {
			if err := c.wb.CancelAll(ctx); err != nil {
				return err
			}
			c.bumpClearFence()
			c.l1.clear()
		}
		c.stats.clears.Add(1)
		c.emitClear(ctx, CacheTiers.L1, event.Reason)
	case InvalidationActions.DELETE:
		// Invalidate local L1 entries BEFORE any cancellable write-behind wait.
		c.bumpKeyFence(event.Keys...)
		for _, ek := range event.Keys {
			c.l1.deleteByEncoded(ek)
		}
		// Only cancel local write-behind on explicit DELETE events; L1-only EVICTION/EXPIRED
		// and peer WRITE notifications must not discard local L2 writes.
		if c.wb != nil && event.Reason == InvalidationReasons.DELETE {
			if err := c.wb.CancelByEncoded(ctx, event.Keys...); err != nil {
				return err
			}
		}
		for _, ek := range event.Keys {
			c.stats.deletes.Add(1)
			c.emitDelete(ctx, ek, CacheTiers.L1, event.Reason)
		}
	}
	return nil
}

func (c *TieredCache[K, V]) Stats() CacheStatsSnapshot {
	entries, cost := c.l1.metrics()
	return CacheStatsSnapshot{
		L1Hits:      c.stats.l1Hits.Load(),
		L1Misses:    c.stats.l1Misses.Load(),
		L2Hits:      c.stats.l2Hits.Load(),
		L2Misses:    c.stats.l2Misses.Load(),
		Loads:       c.stats.loads.Load(),
		LoadErrors:  c.stats.loadErrors.Load(),
		L2Errors:    c.stats.l2Errors.Load(),
		Sets:        c.stats.sets.Load(),
		Deletes:     c.stats.deletes.Load(),
		Clears:      c.stats.clears.Load(),
		Evictions:   c.stats.evictions.Load(),
		Expirations: c.stats.expirations.Load(),
		Entries:     entries,
		Cost:        cost,
	}
}

func (c *TieredCache[K, V]) Close() Error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		if c.janitorStop != nil {
			close(c.janitorStop)
			<-c.janitorDone
		}
		if c.wb != nil {
			c.wb.Close()
		}
	})
	return nil
}

// SweepExpired triggers an immediate L1 expiration sweep (useful in deterministic tests or manual maintenance).
func (c *TieredCache[K, V]) SweepExpired(ctx context.Context) int {
	expired := c.l1.sweepExpired(c.clock.Now())
	if len(expired) == 0 {
		return 0
	}
	keys := make([]string, len(expired))
	for i, item := range expired {
		c.stats.expirations.Add(1)
		c.emitEvict(ctx, item.encodedKey, InvalidationReasons.EXPIRED)
		keys[i] = item.encodedKey
	}
	c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.EXPIRED, keys)
	return len(expired)
}

func (c *TieredCache[K, V]) getInternal(ctx context.Context, key K, encodedKey string) (Optional[V], bool, Error) {
	if val, found, err := c.getL1Only(ctx, key, encodedKey); err != nil || found {
		return val, found, err
	}
	fence := c.captureFence(encodedKey)
	raw, found, err := c.getL2Raw(ctx, key, encodedKey, fence)
	if err != nil || !found || raw.IsEmpty() {
		return raw, found, err
	}
	v, _ := raw.Get()
	cloned, cloneErr := cloneValue(v, c.cfg.CloneMode, c.copier, c.codec)
	if cloneErr != nil {
		return OptionalEmpty[V](), false, cloneErr
	}
	return OptionalOf(cloned), true, nil
}

func (c *TieredCache[K, V]) getL1Raw(ctx context.Context, key K, encodedKey string) (Optional[V], bool) {
	now := c.clock.Now()
	entry, found, expired := c.l1.get(key, encodedKey, now)
	if expired {
		c.stats.expirations.Add(1)
		c.emitEvict(ctx, encodedKey, InvalidationReasons.EXPIRED)
		c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.EXPIRED, []string{encodedKey})
	}
	if found {
		c.stats.l1Hits.Add(1)
		c.emitHit(ctx, encodedKey, CacheTiers.L1)
		if entry.negative {
			return OptionalEmpty[V](), true
		}
		return OptionalOf(entry.value), true
	}

	c.stats.l1Misses.Add(1)
	c.emitMiss(ctx, encodedKey, CacheTiers.L1)
	return OptionalEmpty[V](), false
}

func (c *TieredCache[K, V]) getL1Only(ctx context.Context, key K, encodedKey string) (Optional[V], bool, Error) {
	raw, found := c.getL1Raw(ctx, key, encodedKey)
	if !found || raw.IsEmpty() {
		return raw, found, nil
	}
	v, _ := raw.Get()
	cloned, cloneErr := cloneValue(v, c.cfg.CloneMode, c.copier, c.codec)
	if cloneErr != nil {
		return OptionalEmpty[V](), false, cloneErr
	}
	return OptionalOf(cloned), true, nil
}

func (c *TieredCache[K, V]) getL2Raw(ctx context.Context, key K, encodedKey string, fence fenceToken) (Optional[V], bool, Error) {
	if c.l2 == nil {
		return OptionalEmpty[V](), false, nil
	}
	now := c.clock.Now()

	gen, err := c.currentGeneration(ctx)
	if err != nil {
		if handleErr := c.handleL2Error(ctx, encodedKey, err); handleErr != nil {
			return OptionalEmpty[V](), false, handleErr
		}
		return OptionalEmpty[V](), false, nil
	}

	fk := c.formatL2Key(gen, encodedKey)
	l2Opt, l2Err := c.l2.Get(ctx, fk)
	if l2Err != nil {
		if handleErr := c.handleL2Error(ctx, encodedKey, l2Err); handleErr != nil {
			return OptionalEmpty[V](), false, handleErr
		}
		return OptionalEmpty[V](), false, nil
	}

	l2Entry, ok := l2Opt.Get()
	if !ok {
		c.stats.l2Misses.Add(1)
		c.emitMiss(ctx, encodedKey, CacheTiers.L2)
		return OptionalEmpty[V](), false, nil
	}

	c.stats.l2Hits.Add(1)
	c.emitHit(ctx, encodedKey, CacheTiers.L2)

	val, negative, decErr := c.decodeL2Envelope(l2Entry.Value)
	if decErr != nil {
		if handleErr := c.handleL2Error(ctx, encodedKey, decErr); handleErr != nil {
			return OptionalEmpty[V](), false, handleErr
		}
		return OptionalEmpty[V](), false, nil
	}

	c.backfillL1(ctx, key, encodedKey, val, negative, l2Entry, now, &fence)
	if negative {
		return OptionalEmpty[V](), true, nil
	}
	return OptionalOf(val), true, nil
}

func (c *TieredCache[K, V]) setInternalFenced(
	ctx context.Context,
	key K,
	encodedKey string,
	value V,
	entryOpts EntryOptions,
	fence *fenceToken,
) Error {
	now := c.clock.Now()
	storedVal, cloneErr := cloneValue(value, c.cfg.CloneMode, c.copier, c.codec)
	if cloneErr != nil {
		return cloneErr
	}

	if !entryOpts.SkipL1 && c.cfg.WriteMode != WriteModes.WRITE_AROUND {
		c.putL1(ctx, key, encodedKey, storedVal, false, entryOpts, now, time.Time{}, fence)
	} else if c.cfg.WriteMode == WriteModes.WRITE_AROUND {
		c.l1.delete(key, encodedKey)
	}

	if c.l2 != nil && !entryOpts.SkipL2 {
		if fence == nil || c.fenceValid(encodedKey, *fence) {
			if err := c.writeL2(ctx, encodedKey, value, false, c.effectiveL2TTL(entryOpts), true); err != nil {
				return err
			}
		}
	}

	c.stats.sets.Add(1)
	c.emitSet(ctx, encodedKey, CacheTiers.L1)
	c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.WRITE, []string{encodedKey})
	return nil
}

func (c *TieredCache[K, V]) storeNegative(
	ctx context.Context,
	key K,
	encodedKey string,
	entryOpts EntryOptions,
	fence fenceToken,
) Error {
	now := c.clock.Now()
	negOpts := entryOpts
	negOpts.TTL = c.cfg.NegativeCache.TTL
	negOpts.HasTTL = true
	negOpts.TTI = 0
	negOpts.HasTTI = true

	var zero V
	if !negOpts.SkipL1 && c.cfg.WriteMode != WriteModes.WRITE_AROUND {
		c.putL1(ctx, key, encodedKey, zero, true, negOpts, now, time.Time{}, &fence)
	}
	if c.l2 != nil && !negOpts.SkipL2 && c.fenceValid(encodedKey, fence) {
		if err := c.writeL2(ctx, encodedKey, zero, true, c.cfg.NegativeCache.TTL, false); err != nil {
			return err
		}
	}
	c.stats.sets.Add(1)
	c.emitSet(ctx, encodedKey, CacheTiers.L1)
	return nil
}

func (c *TieredCache[K, V]) writeL2(
	ctx context.Context,
	encodedKey string,
	value V,
	negative bool,
	ttl time.Duration,
	notify bool,
) Error {
	gen, err := c.currentGeneration(ctx)
	if err != nil {
		return c.handleL2Error(ctx, encodedKey, err)
	}
	raw, encErr := c.encodeL2Envelope(value, negative)
	if encErr != nil {
		return encErr
	}
	fk := c.formatL2Key(gen, encodedKey)
	if c.wb != nil {
		c.wb.Enqueue(fk, encodedKey, raw, ttl, notify)
		return nil
	}
	if err := c.l2.Set(ctx, fk, raw, ttl); err != nil {
		return c.handleL2Error(ctx, encodedKey, err)
	}
	return nil
}

func (c *TieredCache[K, V]) finishDelete(ctx context.Context, encodedKeys []string) Error {
	if c.wb != nil {
		if err := c.wb.CancelByEncoded(ctx, encodedKeys...); err != nil {
			return err
		}
	}
	if c.l2 != nil {
		// Fetch the current L2 generation directly (bypassing GenRefreshTTL) so Delete
		// targets the latest namespace even if a peer recently ran Clear + Set.
		gen, err := c.fetchAndInstallGeneration(ctx)
		if err != nil {
			if handleErr := c.handleL2Error(ctx, "", err); handleErr != nil {
				return handleErr
			}
		} else {
			fullKeys := make([]string, len(encodedKeys))
			for i, ek := range encodedKeys {
				fullKeys[i] = c.formatL2Key(gen, ek)
			}
			if delErr := c.l2.Delete(ctx, fullKeys...); delErr != nil {
				if handleErr := c.handleL2Error(ctx, "", delErr); handleErr != nil {
					return handleErr
				}
			}
			// Fence and evict L1 again after L2 delete completes so readers that
			// fetched from L2 before deletion cannot repopulate L1.
			c.bumpKeyFence(encodedKeys...)
			for _, ek := range encodedKeys {
				c.l1.deleteByEncoded(ek)
			}
		}
	}

	for _, ek := range encodedKeys {
		c.stats.deletes.Add(1)
		c.emitDelete(ctx, ek, CacheTiers.L1, InvalidationReasons.DELETE)
	}
	c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.DELETE, encodedKeys)
	return nil
}

//nolint:revive // flag-parameter: internal helper distinguishing positive vs negative L2 entries
func (c *TieredCache[K, V]) backfillL1(
	ctx context.Context,
	key K,
	encodedKey string,
	value V,
	negative bool,
	l2Entry L2Entry,
	now time.Time,
	fence *fenceToken,
) {
	l1TTL := c.cfg.TTL
	if negative {
		l1TTL = c.cfg.NegativeCache.TTL
	}
	var maxDeadline time.Time
	if l2Entry.HasTTL && l2Entry.TTL > 0 {
		maxDeadline = now.Add(l2Entry.TTL)
		if l1TTL == 0 || l2Entry.TTL < l1TTL {
			l1TTL = l2Entry.TTL
		}
	}
	opts := EntryOptions{
		TTL:    l1TTL,
		HasTTL: true,
		TTI:    c.cfg.TTI,
		HasTTI: true,
	}
	if negative {
		opts.TTI = 0
	}
	c.putL1(ctx, key, encodedKey, value, negative, opts, now, maxDeadline, fence)
}

//nolint:revive // flag-parameter: internal helper distinguishing positive vs negative L1 entries
func (c *TieredCache[K, V]) putL1(
	ctx context.Context,
	key K,
	encodedKey string,
	value V,
	negative bool,
	opts EntryOptions,
	now time.Time,
	maxDeadline time.Time,
	fence *fenceToken,
) {
	ttl := c.cfg.TTL
	if opts.HasTTL {
		ttl = opts.TTL
	}
	tti := c.cfg.TTI
	if opts.HasTTI {
		tti = opts.TTI
	}

	var ttlDeadline time.Time
	if ttl > 0 {
		ttlDeadline = now.Add(applyJitter(ttl, c.cfg.TTLJitter))
		if !maxDeadline.IsZero() && ttlDeadline.After(maxDeadline) {
			ttlDeadline = maxDeadline
		}
	}

	expiry := ttlDeadline
	if tti > 0 {
		ttiExpiry := now.Add(applyJitter(tti, c.cfg.TTLJitter))
		if !maxDeadline.IsZero() && ttiExpiry.After(maxDeadline) {
			ttiExpiry = maxDeadline
		}
		if expiry.IsZero() || ttiExpiry.Before(expiry) {
			expiry = ttiExpiry
		}
	}

	cost := opts.Cost
	if cost <= 0 {
		if c.weigher != nil && !negative {
			cost = max(c.weigher.Weigh(key, value), 1)
		} else {
			cost = 1
		}
	}

	var allow func() bool
	if fence != nil {
		tok := *fence
		allow = func() bool {
			return c.fenceValid(encodedKey, tok)
		}
	}

	evicted := c.l1.set(&l1Entry[K, V]{
		key:         key,
		encodedKey:  encodedKey,
		value:       value,
		expiry:      expiry,
		ttlDeadline: ttlDeadline,
		tti:         tti,
		cost:        cost,
		negative:    negative,
	}, now, allow)

	if len(evicted) > 0 {
		evictedKeys := make([]string, 0, len(evicted))
		expiredKeys := make([]string, 0)
		for _, item := range evicted {
			if item.reason == InvalidationReasons.EXPIRED {
				c.stats.expirations.Add(1)
				expiredKeys = append(expiredKeys, item.encodedKey)
			} else {
				c.stats.evictions.Add(1)
				evictedKeys = append(evictedKeys, item.encodedKey)
			}
			c.emitEvict(ctx, item.encodedKey, item.reason)
		}
		if len(evictedKeys) > 0 {
			c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.EVICTION, evictedKeys)
		}
		if len(expiredKeys) > 0 {
			c.publishInvalidation(ctx, InvalidationActions.DELETE, InvalidationReasons.EXPIRED, expiredKeys)
		}
	}
}

func (c *TieredCache[K, V]) effectiveL2TTL(opts EntryOptions) time.Duration {
	if opts.HasTTL {
		return opts.TTL
	}
	if c.cfg.L2.TTL > 0 {
		return c.cfg.L2.TTL
	}
	return c.cfg.TTL
}

func (c *TieredCache[K, V]) encodeL2Envelope(value V, negative bool) ([]byte, Error) { //nolint:revive // flag-parameter: internal envelope marker selector
	if negative {
		return []byte{l2EnvelopeNegative}, nil
	}
	raw, err := c.codec.Marshal(value)
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(raw)+1)
	out[0] = l2EnvelopePositive
	copy(out[1:], raw)
	return out, nil
}

func (c *TieredCache[K, V]) decodeL2Envelope(data []byte) (val V, negative bool, err Error) {
	var zero V
	if len(data) == 0 {
		return zero, false, NewCacheError(CacheCodecErrorName, "empty L2 payload")
	}
	switch data[0] {
	case l2EnvelopeNegative:
		return zero, true, nil
	case l2EnvelopePositive:
		var out V
		if err := c.codec.Unmarshal(data[1:], &out); err != nil {
			return zero, false, err
		}
		return out, false, nil
	default:
		return zero, false, NewCacheError(CacheCodecErrorName, "unknown L2 payload envelope marker")
	}
}

var l2SegmentEscaper = strings.NewReplacer("%", "%25", ":", "%3A")

func escapeL2Segment(s string) string {
	return l2SegmentEscaper.Replace(s)
}

func (c *TieredCache[K, V]) genKey() string {
	return c.keyPrefix + ":" + c.escapedName + genSuffix
}

func (c *TieredCache[K, V]) formatL2Key(gen uint64, encodedKey string) string {
	return c.keyPrefix + ":" + c.escapedName + ":g" + strconv.FormatUint(gen, 10) + ":" + encodedKey
}

func (c *TieredCache[K, V]) currentGeneration(ctx context.Context) (uint64, Error) {
	now := c.clock.Now()
	c.genMu.RLock()
	if !c.genFetchedAt.IsZero() && c.cfg.L2.GenRefreshTTL > 0 && now.Sub(c.genFetchedAt) < c.cfg.L2.GenRefreshTTL {
		g := c.gen
		c.genMu.RUnlock()
		return g, nil
	}
	c.genMu.RUnlock()
	return c.fetchAndInstallGeneration(ctx)
}

func (c *TieredCache[K, V]) fetchAndInstallGeneration(ctx context.Context) (uint64, Error) {
	for {
		now := c.clock.Now()
		c.genMu.Lock()
		epoch := c.genEpoch
		c.fetchSeq++
		ticket := c.fetchSeq
		c.genMu.Unlock()

		g, err := c.l2.GetGeneration(ctx, c.genKey())
		if err != nil {
			return 0, err
		}

		c.genMu.Lock()
		if c.genEpoch == epoch {
			if ticket > c.installedSeq {
				c.installedSeq = ticket
				c.gen = g
				c.genFetchedAt = now
				c.genMu.Unlock()
				return g, nil
			}
			latest := c.gen
			c.genMu.Unlock()
			return latest, nil
		}
		if !c.genFetchedAt.IsZero() {
			latest := c.gen
			c.genMu.Unlock()
			return latest, nil
		}
		c.genMu.Unlock()
	}
}

func (c *TieredCache[K, V]) handleL2Error(ctx context.Context, key string, err Error) Error {
	c.recordL2Error(ctx, key, err)
	if c.cfg.FailMode == FailModes.FAIL_CLOSED {
		return err
	}
	return nil
}

func (c *TieredCache[K, V]) recordL2Error(ctx context.Context, key string, err Error) {
	c.stats.l2Errors.Add(1)
	if c.logger != nil {
		c.logger.WarnContext(ctx, "L2 cache operation failed", "cache", c.name, "key", key, "error", err.Error())
	}
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: CacheTiers.L2, Err: err}
	for _, l := range c.listeners {
		l.OnL2Error(ctx, ev)
	}
}

func (c *TieredCache[K, V]) publishInvalidation(
	ctx context.Context,
	action InvalidationAction,
	reason InvalidationReason,
	keys []string,
) {
	if c.invalidationBus == nil || !c.cfg.Invalidation.ShouldPropagate(reason) {
		return
	}
	event := &InvalidationEvent{
		Timestamp:  c.clock.Now(),
		InstanceID: c.instanceID,
		KeyPrefix:  c.keyPrefix,
		CacheName:  c.name,
		Keys:       keys,
		Action:     action,
		Reason:     reason,
	}
	if err := c.invalidationBus.Publish(ctx, event); err != nil && c.logger != nil {
		c.logger.WarnContext(ctx, "Failed to publish cache invalidation event", "cache", c.name, "error", err.Error())
	}
}

func (c *TieredCache[K, V]) emitHit(ctx context.Context, key string, tier CacheTier) {
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: tier}
	for _, l := range c.listeners {
		l.OnHit(ctx, ev)
	}
}

func (c *TieredCache[K, V]) emitMiss(ctx context.Context, key string, tier CacheTier) {
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: tier}
	for _, l := range c.listeners {
		l.OnMiss(ctx, ev)
	}
}

func (c *TieredCache[K, V]) emitSet(ctx context.Context, key string, tier CacheTier) {
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: tier}
	for _, l := range c.listeners {
		l.OnSet(ctx, ev)
	}
}

func (c *TieredCache[K, V]) emitEvict(ctx context.Context, key string, reason InvalidationReason) {
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: CacheTiers.L1, Reason: reason}
	for _, l := range c.listeners {
		l.OnEvict(ctx, ev)
	}
}

func (c *TieredCache[K, V]) emitDelete(ctx context.Context, key string, tier CacheTier, reason InvalidationReason) {
	ev := &CacheEvent{CacheName: c.name, Key: key, Tier: tier, Reason: reason}
	for _, l := range c.listeners {
		l.OnDelete(ctx, ev)
	}
}

func (c *TieredCache[K, V]) emitClear(ctx context.Context, tier CacheTier, reason InvalidationReason) {
	ev := &CacheEvent{CacheName: c.name, Tier: tier, Reason: reason}
	for _, l := range c.listeners {
		l.OnClear(ctx, ev)
	}
}

// InvalidationBus returns the [InvalidationBus] this cache is enrolled on (or nil if none).
func (c *TieredCache[K, V]) InvalidationBus() InvalidationBus {
	return c.invalidationBus
}

func (c *TieredCache[K, V]) runJanitor(interval time.Duration) {
	defer close(c.janitorDone)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			c.SweepExpired(context.Background())
		case <-c.janitorStop:
			return
		}
	}
}

func applyJitter(ttl time.Duration, jitter float64) time.Duration {
	if jitter <= 0 {
		return ttl
	}
	//nolint:gosec // G404: TTL jitter does not require cryptographic randomness
	factor := 1.0 + (rand.Float64()*2.0-1.0)*jitter
	adjusted := max(time.Duration(float64(ttl)*factor), time.Nanosecond)
	return adjusted
}
