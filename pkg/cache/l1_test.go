package cache

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/lang"
	raystesting "github.com/BeamFoundry/rays/pkg/testing"
)

type failingCodec struct {
	marshalErr   Error
	unmarshalErr Error
}

func (f failingCodec) Name() string { return "FAIL" }

func (f failingCodec) Marshal(_ any) ([]byte, Error) {
	if f.marshalErr != nil {
		return nil, f.marshalErr
	}
	return []byte(`"ok"`), nil
}

func (f failingCodec) Unmarshal(_ []byte, _ any) Error {
	return f.unmarshalErr
}

type emptyPolicy[K comparable] struct{}

func (emptyPolicy[K]) Name() string                 { return "EMPTY" }
func (emptyPolicy[K]) OnAdd(K, int64, time.Time)    {}
func (emptyPolicy[K]) OnAccess(K)                   {}
func (emptyPolicy[K]) OnUpdate(K, int64, time.Time) {}
func (emptyPolicy[K]) OnRemove(K)                   {}
func (emptyPolicy[K]) Evict() (K, bool)             { var z K; return z, false }
func (emptyPolicy[K]) Len() int                     { return 0 }
func (emptyPolicy[K]) Clear()                       {}

type racingManager struct {
	*DefaultCacheManager
	codecErr    Error
	registerErr Error
	injectOnReg UntypedCache
}

func (r *racingManager) ResolveCodec(ct CodecType, comp CompressionType) (Codec, Error) {
	if r.codecErr != nil {
		return nil, r.codecErr
	}
	return r.DefaultCacheManager.ResolveCodec(ct, comp)
}

func (r *racingManager) Register(c UntypedCache) Error {
	if r.injectOnReg != nil {
		//nolint:errcheck // Test helper injects racing cache winner before returning duplicate error
		_ = r.DefaultCacheManager.Register(r.injectOnReg)
		return NewCacheError(CacheConfigErrorName, "already registered")
	}
	if r.registerErr != nil {
		return r.registerErr
	}
	return r.DefaultCacheManager.Register(c)
}

type badServiceWithUnexportedRef struct {
	CacheRefs
	secret     CacheRef[string, string] `@:"Inject,Cache{,Name=users}"`
	OnlyInject string                   `@:"Inject"`
}

var _ = Describe("Cache Internal Edge Cases (100% Statement Coverage)", func() {
	It("covers cloneValue edge cases (AUTO deep-copy, CODEC nil/marshal/unmarshal errors, unaddressable struct)", func() {
		type inner struct {
			V int
		}
		// AUTO fallback to deepCopyValue
		v, err := cloneValue(inner{V: 7}, CloneModes.AUTO, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(v.V).To(Equal(7))

		// Unaddressable struct inside interface
		var boxed any = inner{V: 9}
		bc, err := cloneValue(boxed, CloneModes.DEEP_COPY, nil, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(bc.(inner).V).To(Equal(9))

		// Nil interface returns typed zero value without panicking
		var nilAny any
		Expect(DeepCopy(nilAny)).To(BeNil())

		// Named pointer type preserved through deep copy
		type namedPtr *int
		nv := 123
		np := namedPtr(&nv)
		npCopy := DeepCopy(np)
		Expect(*npCopy).To(Equal(123))
		*npCopy = 999
		Expect(nv).To(Equal(123))

		// Empty non-nil slice, cyclic slice, and cyclic map
		emptySl := []int{}
		Expect(DeepCopy(emptySl)).NotTo(BeNil())

		cycSl := make([]any, 1)
		cycSl[0] = cycSl
		cycSlCopy := DeepCopy(cycSl)
		Expect(cycSlCopy[0].([]any)).To(HaveLen(1))
		Expect(&cycSlCopy[0].([]any)[0]).To(BeIdenticalTo(&cycSlCopy[0]))
		Expect(&cycSlCopy[0]).ToNot(BeIdenticalTo(&cycSl[0]))

		cycMap := make(map[string]any)
		cycMap["self"] = cycMap
		cycMapCopy := DeepCopy(cycMap)
		Expect(cycMapCopy["self"].(map[string]any)["self"]).NotTo(BeNil())

		// CODEC nil codec error
		_, err = cloneValue(inner{V: 1}, CloneModes.CODEC, nil, nil)
		Expect(err).To(HaveOccurred())

		// CODEC marshal error
		boom := NewCacheError(CacheCodecErrorName, "boom")
		_, err = cloneValue(inner{V: 1}, CloneModes.CODEC, nil, failingCodec{marshalErr: boom})
		Expect(err).To(HaveOccurred())

		// CODEC unmarshal error
		_, err = cloneValue(inner{V: 1}, CloneModes.CODEC, nil, failingCodec{unmarshalErr: boom})
		Expect(err).To(HaveOccurred())
	})

	It("covers shardedL1 emptyPolicy break, TLRU expired eviction, and writeBehind error/close/cancelAll/ticker", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})

		// Empty policy stops evict loop cleanly
		cfg := DefaultCacheConfig()
		cfg.MaxEntries = 1
		cfg.JanitorInterval = 0
		l1, err := newShardedL1[string, string](&cfg, emptyPolicy[string]{}, clk)
		Expect(err).NotTo(HaveOccurred())
		l1.set(&l1Entry[string, string]{key: "a", encodedKey: "a", cost: 1}, clk.Now(), nil)
		l1.set(&l1Entry[string, string]{key: "b", encodedKey: "b", cost: 1}, clk.Now(), nil)

		// Shard budget clamping (MaxEntries < Shards and MaxCost < Shards) and remainder distribution
		smallCfg := DefaultCacheConfig()
		smallCfg.Shards = 8
		smallCfg.MaxEntries = 5
		smallCfg.MaxCost = 3
		smallCfg.JanitorInterval = 0
		l1Small, err := newShardedL1[string, string](&smallCfg, nil, clk)
		Expect(err).NotTo(HaveOccurred())
		Expect(l1Small.shards).To(HaveLen(3))
		totalEntriesLimit := 0
		totalCostLimit := int64(0)
		for _, sh := range l1Small.shards {
			totalEntriesLimit += sh.maxEntries
			totalCostLimit += sh.maxCost
		}
		Expect(totalEntriesLimit).To(Equal(5))
		Expect(totalCostLimit).To(Equal(int64(3)))

		remCostCfg := DefaultCacheConfig()
		remCostCfg.Shards = 2
		remCostCfg.MaxEntries = 4
		remCostCfg.MaxCost = 5
		remCostCfg.JanitorInterval = 0
		l1RemCost, err := newShardedL1[string, string](&remCostCfg, nil, clk)
		Expect(err).NotTo(HaveOccurred())
		Expect(l1RemCost.shards[0].maxCost + l1RemCost.shards[1].maxCost).To(Equal(int64(5)))

		// Cost overflow accounting & clamping
		var cc costCounter
		cc.add(math.MaxInt64)
		cc.add(math.MaxInt64)
		Expect(cc.exceeds(math.MaxInt64)).To(BeTrue())
		Expect(cc.clampedInt64()).To(Equal(int64(math.MaxInt64)))
		cc.sub(math.MaxInt64)
		Expect(cc.clampedInt64()).To(Equal(int64(math.MaxInt64)))

		// TTI refresh is capped at absolute TTL deadline (while TTL=0 stays unbounded)
		ttiCapCfg := DefaultCacheConfig()
		ttiCapCfg.TTL = 10 * time.Second
		ttiCapCfg.TTI = 6 * time.Second
		ttiCapCfg.JanitorInterval = 0
		ttiCapCache, err := NewCache[string, string]("tti-cap", WithConfig[string, string](ttiCapCfg), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(ttiCapCache.Close()).NotTo(HaveOccurred()) }()
		Expect(ttiCapCache.Set(ctx, "k", "v")).NotTo(HaveOccurred())
		clk.Advance(5 * time.Second) // t=5s, refresh TTI (+6s would be 11s, capped at 10s)
		optCap, err := ttiCapCache.Get(ctx, "k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optCap.IsPresent()).To(BeTrue())
		clk.Advance(5 * time.Second) // t=10s -> must be expired!
		optCap, err = ttiCapCache.Get(ctx, "k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optCap.IsEmpty()).To(BeTrue())

		// TLRU eviction of expired item during Set triggers EXPIRED reason & bus propagation
		bus := cachetesting.NewRecordingInvalidationBus(false)
		bus.SetPublishError(NewCacheError(CacheErrorName, "bus down"))
		tlruCfg := DefaultCacheConfig()
		tlruCfg.Policy = EvictionPolicies.TLRU
		tlruCfg.MaxEntries = 1
		tlruCfg.TTL = 5 * time.Second
		tlruCfg.JanitorInterval = 0
		tlruCfg.Invalidation.PropagateEvictions = true
		tlruCfg.Invalidation.PropagateExpirations = true
		c, err := NewCache[string, string](
			"tlru",
			WithConfig[string, string](tlruCfg),
			WithClock[string, string](clk),
			WithInvalidationBus[string, string](bus),
			WithLogger[string, string](raystesting.GetContainer().Logger()),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(c.Close()).NotTo(HaveOccurred()) }()

		Expect(c.Set(ctx, "k1", "v1")).NotTo(HaveOccurred())
		clk.Advance(10 * time.Second)
		Expect(c.Set(ctx, "k2", "v2")).NotTo(HaveOccurred()) // evicts expired k1!
		Expect(c.Set(ctx, "k3", "v3")).NotTo(HaveOccurred()) // evicts live k2!
		Expect(c.(*TieredCache[string, string]).SweepExpired(ctx)).To(Equal(0))
		clk.Advance(10 * time.Second)
		Expect(c.(*TieredCache[string, string]).SweepExpired(ctx)).To(Equal(1))

		// WriteBehind ticker, CancelAll via Clear, SetMany error callback, Enqueue after Close, double Close
		l2 := cachetesting.NewFakeL2Store("l2", clk)
		l2.SetSetError(NewCacheError(CacheL2ErrorName, "wb fail"))
		wbCfg := DefaultCacheConfig()
		wbCfg.JanitorInterval = 0
		wbCfg.WriteMode = WriteModes.WRITE_BEHIND
		wbCfg.WriteBehind = WriteBehindConfig{BufferSize: 4, BatchSize: 4, FlushInterval: 10 * time.Millisecond}
		wbc, err := NewCache[string, string](
			"wb-edge",
			WithConfig[string, string](wbCfg),
			WithL2Store[string, string](l2),
			WithClock[string, string](clk),
			WithLogger[string, string](raystesting.GetContainer().Logger()),
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(wbc.Set(ctx, "a", "1")).NotTo(HaveOccurred())
		Eventually(func() int64 {
			return wbc.Stats().L2Errors
		}, time.Second, 5*time.Millisecond).Should(BeNumerically(">=", int64(1)))
		Expect(wbc.Set(ctx, "b", "2")).NotTo(HaveOccurred())
		Expect(wbc.Clear(ctx)).NotTo(HaveOccurred()) // exercises CancelAll
		wbQueue := wbc.(*TieredCache[string, string]).wb
		Expect(wbc.Close()).NotTo(HaveOccurred())
		wbQueue.Close()                                               // idempotent close
		wbQueue.Enqueue("after-close", "after", []byte("x"), 0, true) // enqueue after close is ignored

		// Deterministic write-behind flushCh trigger (BatchSize=1, FlushInterval=1h) + post-flush notify + TTL expiry drop
		l2Flush := cachetesting.NewFakeL2Store("l2-flush", clk)
		var flushedKeys []string
		var flushedMu sync.Mutex
		wbFlush := newWriteBehindQueue(l2Flush, clk, WriteBehindConfig{BufferSize: 4, BatchSize: 1, FlushInterval: time.Hour}, nil, func(_ context.Context, keys []string) {
			flushedMu.Lock()
			flushedKeys = append(flushedKeys, keys...)
			flushedMu.Unlock()
		})
		Expect(wbFlush.CancelByEncoded(ctx)).NotTo(HaveOccurred()) // empty no-op
		wbFlush.Enqueue("f1", "ek1", []byte("1"), 5*time.Second, true)
		Eventually(func() int {
			_, sets, _ := l2Flush.CallCounts()
			return sets
		}, time.Second, time.Millisecond).Should(Equal(1))
		Eventually(func() []string {
			flushedMu.Lock()
			defer flushedMu.Unlock()
			return append([]string(nil), flushedKeys...)
		}, time.Second, time.Millisecond).Should(ContainElement("ek1"))
		wbFlush.Close()

		// Write-behind drops expired pending writes and removes canceled keys from order
		wbExp := newWriteBehindQueue(l2Flush, clk, WriteBehindConfig{BufferSize: 4, BatchSize: 10, FlushInterval: time.Hour}, nil, nil)
		wbExp.Enqueue("exp-k", "exp-ek", []byte("old"), 2*time.Second, true)
		wbExp.Enqueue("cancel-k", "cancel-ek", []byte("c"), 10*time.Second, true)
		wbExp.Enqueue("keep-k", "keep-ek", []byte("k"), 10*time.Second, true)
		Expect(wbExp.CancelByEncoded(ctx, "cancel-ek")).NotTo(HaveOccurred())
		wbExp.Enqueue("cancel-k", "cancel-ek", []byte("c2"), 10*time.Second, true)
		clk.Advance(3 * time.Second) // exp-k expires, keep-k & cancel-k have 7s remaining
		wbExp.Flush(ctx)
		optExp, err := l2Flush.Get(ctx, "exp-k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optExp.IsEmpty()).To(BeTrue())
		optKeep, err := l2Flush.Get(ctx, "keep-k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optKeep.IsPresent()).To(BeTrue())
		Expect(optKeep.OrElse(L2Entry{}).TTL).To(Equal(7 * time.Second))
		optRe, err := l2Flush.Get(ctx, "cancel-k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optRe.IsPresent()).To(BeTrue())
		wbExp.Close()

		// Conservative TTL bucketing batches entries with slightly different remaining TTLs into one SetMany call
		l2Bucket := cachetesting.NewFakeL2Store("l2-bucket", clk)
		wbBucket := newWriteBehindQueue(l2Bucket, clk, WriteBehindConfig{BufferSize: 8, BatchSize: 8, FlushInterval: time.Hour}, nil, nil)
		wbBucket.Enqueue("b1", "b1", []byte("1"), 5*time.Second, true)
		clk.Advance(20 * time.Millisecond)
		wbBucket.Enqueue("b2", "b2", []byte("2"), 5*time.Second, true)
		clk.Advance(10 * time.Millisecond) // remaining TTLs are 4.97s and 4.99s -> both bucket to 4.9s
		wbBucket.Enqueue("b3", "b3", []byte("3"), 55*time.Millisecond, false)
		wbBucket.Enqueue("b4", "b4", []byte("4"), 5*time.Millisecond, false)
		wbBucket.Flush(ctx)
		wbBucket.Close()
		_, bucketSets, _ := l2Bucket.CallCounts()
		Expect(bucketSets).To(Equal(3)) // 1 batched call for {b1,b2}, 1 for b3 (50ms), 1 for b4 (5ms)

		// Deterministic write-behind buffer saturation eviction (maxBuffer=2, batchSize=10)
		wbSat := newWriteBehindQueue(l2, clk, WriteBehindConfig{BufferSize: 2, BatchSize: 10, FlushInterval: time.Hour}, nil, nil)
		wbSat.Enqueue("s1", "s1", []byte("1"), 0, false)
		wbSat.Enqueue("s2", "s2", []byte("2"), 0, false)
		wbSat.Enqueue("s3", "s3", []byte("3"), 0, false) // evicts s1
		wbSat.Close()
	})

	It("covers TieredCache keyEncoder errors, clone errors, GetMany edge cases, and L2 codec/negative errors", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})
		l2 := cachetesting.NewFakeL2Store("l2", clk)
		keyBoom := NewCacheError(CacheCodecErrorName, "bad key")
		copyBoom := NewCacheError(CacheErrorName, "bad copy")

		// KeyEncoder error paths across all methods
		badKeyCfg := DefaultCacheConfig()
		badKeyCfg.JanitorInterval = 0
		kc, err := NewCache[string, string](
			"badkey",
			WithConfig[string, string](badKeyCfg),
			WithKeyEncoder[string, string](KeyEncoderFunc[string](func(string) (string, Error) { return "", keyBoom })),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(kc.Close()).NotTo(HaveOccurred()) }()
		_, err = kc.Get(ctx, "k")
		Expect(err).To(HaveOccurred())
		_, err = kc.GetOrLoad(ctx, "k", func(context.Context) (Optional[string], Error) { return OptionalOf("v"), nil })
		Expect(err).To(HaveOccurred())
		Expect(kc.Set(ctx, "k", "v")).To(HaveOccurred())
		Expect(kc.Delete(ctx, "k")).To(HaveOccurred())
		_, err = kc.GetMany(ctx, []string{"k"})
		Expect(err).To(HaveOccurred())
		Expect(kc.SetMany(ctx, map[string]string{"k": "v"})).To(HaveOccurred())
		Expect(kc.DeleteMany(ctx, []string{"k"})).To(HaveOccurred())

		// Clone errors in Get, GetOrLoad, GetMany, SetMany
		cloneCfg := DefaultCacheConfig()
		cloneCfg.JanitorInterval = 0
		cloneCfg.CloneMode = CloneModes.AUTO
		failOnSecond := 0
		cc, err := NewCache[string, string](
			"badclone",
			WithConfig[string, string](cloneCfg),
			WithL2Store[string, string](l2),
			WithClock[string, string](clk),
			WithCopier[string, string](CopierFunc[string](func(v string) (string, Error) {
				failOnSecond++
				if failOnSecond%2 == 0 {
					return "", copyBoom
				}
				return v, nil
			})),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(cc.Close()).NotTo(HaveOccurred()) }()

		Expect(cc.Set(ctx, "k1", "v1")).NotTo(HaveOccurred()) // call 1 ok
		_, err = cc.Get(ctx, "k1")                            // call 2 fails
		Expect(err).To(HaveOccurred())
		failOnSecond = 1
		_, err = cc.GetOrLoad(ctx, "k1", func(context.Context) (Optional[string], Error) {
			return OptionalOf("v1"), nil
		})
		Expect(err).To(HaveOccurred())

		failOnSecond = 0
		Expect(cc.SetMany(ctx, map[string]string{"k2": "v2"})).NotTo(HaveOccurred()) // call 1 ok
		_, err = cc.GetMany(ctx, []string{"k2"})                                     // call 2 fails
		Expect(err).To(HaveOccurred())

		failOnSecond = 1 // next call (2) fails immediately in SetMany
		Expect(cc.SetMany(ctx, map[string]string{"k3": "v3"})).To(HaveOccurred())

		// GetOrLoad clone error after loader succeeds (Set uses call 1 ok, return clone uses call 2 fail)
		failOnSecond = 0
		_, err = cc.GetOrLoad(ctx, "k4", func(context.Context) (Optional[string], Error) {
			return OptionalOf("v4"), nil
		})
		Expect(err).To(HaveOccurred())

		// L2 hit clone error in Get & GetMany
		Expect(l2.Set(ctx, "rays:cache:badclone:g0:l2hit", []byte{l2EnvelopePositive, '"', 'x', '"'}, 0)).NotTo(HaveOccurred())
		failOnSecond = 1 // call 2 fails on L2 hit clone
		_, err = cc.Get(ctx, "l2hit")
		Expect(err).To(HaveOccurred())

		Expect(l2.Set(ctx, "rays:cache:badclone:g0:l2many", []byte{l2EnvelopePositive, '"', 'y', '"'}, 0)).NotTo(HaveOccurred())
		failOnSecond = 1
		_, err = cc.GetMany(ctx, []string{"l2many"})
		Expect(err).To(HaveOccurred())

		// GetMany with expired L1 entry, L1 hit, L1 negative hit, L2 negative hit, L2 bad envelope fail-open
		gmCfg := DefaultCacheConfig()
		gmCfg.JanitorInterval = 0
		gmCfg.TTL = 5 * time.Second
		gmCfg.L2.TTL = 0 // fallback to cfg.TTL in effectiveL2TTL
		gmCfg.NegativeCache.Enabled = true
		gmCfg.NegativeCache.TTL = 5 * time.Second
		gmCfg.FailMode = FailModes.FAIL_OPEN
		l2Listener := &cachetesting.RecordingEventListener{}
		gm, err := NewCache[string, string](
			"gm",
			WithConfig[string, string](gmCfg),
			WithL2Store[string, string](l2),
			WithClock[string, string](clk),
			WithEventListeners[string, string](l2Listener),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(gm.Close()).NotTo(HaveOccurred()) }()

		Expect(gm.Set(ctx, "exp", "old", WithTTL(5*time.Second))).NotTo(HaveOccurred())
		clk.Advance(6 * time.Second)
		Expect(gm.Set(ctx, "live", "ok", WithSkipL2())).NotTo(HaveOccurred())
		// All keys hit L1 -> returns immediately without hitting L2
		l1OnlyRes, err := gm.GetMany(ctx, []string{"live"})
		Expect(err).NotTo(HaveOccurred())
		Expect(l1OnlyRes).To(Equal(map[string]string{"live": "ok"}))

		_, err = gm.GetOrLoad(ctx, "neg1", func(context.Context) (Optional[string], Error) {
			return OptionalEmpty[string](), nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(l2.Set(ctx, "rays:cache:gm:g0:neg2", []byte{l2EnvelopeNegative}, 0)).NotTo(HaveOccurred())
		Expect(l2.Set(ctx, "rays:cache:gm:g0:corrupt", []byte{0x99}, 0)).NotTo(HaveOccurred())

		res, err := gm.GetMany(ctx, []string{"exp", "live", "neg1", "neg2", "corrupt"})
		Expect(err).NotTo(HaveOccurred())
		Expect(res).To(Equal(map[string]string{"live": "ok"}))
		// FAIL_OPEN Get on corrupt L2 payload + Get/GetMany on L2 Get error
		_, err = gm.Get(ctx, "corrupt")
		Expect(err).NotTo(HaveOccurred())
		l2.SetGetError(NewCacheError(CacheL2ErrorName, "get fail"))
		_, err = gm.Get(ctx, "miss-err")
		Expect(err).NotTo(HaveOccurred())
		_, err = gm.GetMany(ctx, []string{"miss-err"})
		Expect(err).NotTo(HaveOccurred())
		Expect(len(l2Listener.L2Errors)).To(BeNumerically(">=", 2))
		l2.SetGetError(nil)

		// GetOrLoad hitting L2 inside singleflight (L1 miss -> L2 hit)
		Expect(l2.Set(ctx, "rays:cache:gm:g0:froml2", []byte{l2EnvelopePositive, '"', 'z', '"'}, 0)).NotTo(HaveOccurred())
		l2Loaded, err := gm.GetOrLoad(ctx, "froml2", func(context.Context) (Optional[string], Error) {
			Fail("should hit L2 before calling loader")
			return OptionalEmpty[string](), nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(l2Loaded.OrElse("")).To(Equal("z"))

		// GetOrLoad L2 FAIL_CLOSED errors on initial get, storeNegative, and setInternal
		fcCfg := DefaultCacheConfig()
		fcCfg.JanitorInterval = 0
		fcCfg.FailMode = FailModes.FAIL_CLOSED
		fcCfg.NegativeCache.Enabled = true
		fcCfg.NegativeCache.TTL = 5 * time.Second
		fc, err := NewCache[string, string](
			"fc-load",
			WithConfig[string, string](fcCfg),
			WithL2Store[string, string](l2),
			WithClock[string, string](clk),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(fc.Close()).NotTo(HaveOccurred()) }()

		l2.SetGetError(NewCacheError(CacheL2ErrorName, "get fail"))
		_, err = fc.GetOrLoad(ctx, "k", func(context.Context) (Optional[string], Error) {
			return OptionalOf("v"), nil
		})
		Expect(err).To(HaveOccurred())
		l2.SetGetError(nil)

		l2.SetSetError(NewCacheError(CacheL2ErrorName, "set fail"))
		_, err = fc.GetOrLoad(ctx, "neg-err", func(context.Context) (Optional[string], Error) {
			return OptionalEmpty[string](), nil
		})
		Expect(err).To(HaveOccurred())
		_, err = fc.GetOrLoad(ctx, "pos-err", func(context.Context) (Optional[string], Error) {
			return OptionalOf("v"), nil
		})
		Expect(err).To(HaveOccurred())
		l2.SetSetError(nil)

		// L2 Marshal error in Set & SetMany
		badEnc, err := NewCache[string, string](
			"badenc",
			WithConfig[string, string](gmCfg),
			WithL2Store[string, string](l2),
			WithCodec[string, string](failingCodec{marshalErr: NewCacheError(CacheCodecErrorName, "enc fail")}),
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(badEnc.Close()).NotTo(HaveOccurred()) }()
		Expect(badEnc.Set(ctx, "a", "1")).To(HaveOccurred())
		Expect(badEnc.SetMany(ctx, map[string]string{"a": "1"})).To(HaveOccurred())

		// ApplyRemoteInvalidation on closed cache is a no-op
		Expect(badEnc.Close()).NotTo(HaveOccurred())
		Expect(badEnc.ApplyRemoteInvalidation(ctx, &InvalidationEvent{Action: InvalidationActions.CLEAR})).NotTo(HaveOccurred())
		Expect(badEnc.ApplyRemoteInvalidation(ctx, nil)).NotTo(HaveOccurred())
	})

	It("covers Manager defaults, L2 reuse, Close L2 error, GetCache races, and CacheRefs PostConstruct", func() {
		clk := cachetesting.NewFakeClock(time.Time{})
		l2 := cachetesting.NewFakeL2Store("l2", clk)
		l2.SetCloseError(NewCacheError(CacheL2ErrorName, "close fail"))

		// Nil config & nil clock & empty bus SubscribeInvalidation
		m0 := NewCacheManager(nil, map[string]L2StoreEngine{
			"fake": fakeEngine{store: l2},
		}, nil, OptionalEmpty[InvalidationBus](), nil, nil)
		Expect(m0.SubscribeInvalidation()).NotTo(HaveOccurred())
		// Second ResolveL2 hits cached l2Stores entry
		s1, err := m0.ResolveL2("fake:primary")
		Expect(err).NotTo(HaveOccurred())
		s2, err := m0.ResolveL2("fake:primary")
		Expect(err).NotTo(HaveOccurred())
		Expect(s1.OrElse(nil)).To(BeIdenticalTo(s2.OrElse(nil)))
		// Close returns L2 store close error when caches succeed
		Expect(m0.Close()).To(HaveOccurred())

		// GetCache edge cases via racingManager
		base := NewCacheManager(&ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, nil)
		defer func() { Expect(base.Close()).NotTo(HaveOccurred()) }()

		rm := &racingManager{DefaultCacheManager: base, codecErr: NewCacheError(CacheCodecErrorName, "c fail")}
		_, err = GetCache[string, string](rm, "x")
		Expect(err).To(HaveOccurred())
		rm.codecErr = nil

		// Unknown L2 provider error in GetCache
		badL2Cfg := DefaultCacheConfig()
		badL2Cfg.L2.Provider = "missing:primary"
		_, err = GetCache[string, string](rm, "x2", WithConfig[string, string](badL2Cfg))
		Expect(err).To(HaveOccurred())

		// Invalid CacheConfig error in GetCache
		badCfg := DefaultCacheConfig()
		badCfg.Shards = 0
		_, err = GetCache[string, string](rm, "x3", WithConfig[string, string](badCfg))
		Expect(err).To(HaveOccurred())

		// Concurrent register race: compatible winner returned
		winner, err := NewCache[string, string]("race-ok")
		Expect(err).NotTo(HaveOccurred())
		rm.injectOnReg = winner
		got, err := GetCache[string, string](rm, "race-ok")
		Expect(err).NotTo(HaveOccurred())
		Expect(got).To(BeIdenticalTo(winner))

		// Concurrent register race: incompatible winner returns type mismatch error
		winnerInt, err := NewCache[int, int]("race-bad")
		Expect(err).NotTo(HaveOccurred())
		rm.injectOnReg = winnerInt
		_, err = GetCache[string, string](rm, "race-bad")
		Expect(err).To(HaveOccurred())

		// Register failure with no existing winner returns regErr
		rm.injectOnReg = nil
		rm.registerErr = NewCacheError(CacheErrorName, "reg failed")
		_, err = GetCache[string, string](rm, "race-err")
		Expect(err).To(HaveOccurred())
		rm.registerErr = nil

		// CacheRefs.PostConstruct + unexported field + empty token + type mismatch in BindCacheRefs
		svc := &badServiceWithUnexportedRef{manager: base}
		Expect(svc.PostConstruct(svc)).NotTo(HaveOccurred())
		Expect(svc.secret.Cache()).NotTo(BeNil())

		type mismatchRefSvc struct {
			Bad CacheRef[int, int] `@:"Cache{Name=users}"`
		}
		Expect(BindCacheRefs(&mismatchRefSvc{}, base)).To(HaveOccurred())
	})

	It("isolates singleflight clones, fences stale loads/backfills/generations, and coordinates write-behind deletes", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})

		// 1. Singleflight waiters each receive independent clones
		type box struct{ Name string }
		cloneCfg := DefaultCacheConfig()
		cloneCfg.JanitorInterval = 0
		cloneCfg.CloneMode = CloneModes.DEEP_COPY
		sc, err := NewCache[string, *box]("sf-clone", WithConfig[string, *box](cloneCfg), WithClock[string, *box](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(sc.Close()).NotTo(HaveOccurred()) }()

		started := make(chan struct{})
		release := make(chan struct{})
		var wg sync.WaitGroup
		gotBoxes := make([]*box, 2)
		for i := range 2 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				opt, lErr := sc.GetOrLoad(ctx, "k", func(_ context.Context) (Optional[*box], Error) {
					close(started)
					<-release
					return OptionalOf(&box{Name: "orig"}), nil
				})
				Expect(lErr).NotTo(HaveOccurred())
				gotBoxes[idx], _ = opt.Get()
			}(i)
		}
		Eventually(started, time.Second).Should(BeClosed())
		close(release)
		wg.Wait()
		gotBoxes[0].Name = "mutated-by-caller-0"
		Expect(gotBoxes[1].Name).To(Equal("orig"))

		// 2. GetOrLoad L1 re-check inside flights.Do and invalidation fencing on Delete/Clear
		fenceL2 := cachetesting.NewFakeL2Store("fence-l2", clk)
		fenceCfg := DefaultCacheConfig()
		fenceCfg.JanitorInterval = 0
		fenceCfg.NegativeCache.Enabled = true
		fenceCfg.TTL = 10 * time.Second
		fenceCfg.TTI = 8 * time.Second
		fenceCfg.TTLJitter = 0.5
		fc, err := NewCache[string, string]("fence", WithConfig[string, string](fenceCfg), WithL2Store[string, string](fenceL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(fc.Close()).NotTo(HaveOccurred()) }()

		// Stale GetOrLoad invalidated by Delete mid-flight does not repopulate L1 or L2
		loadStart := make(chan struct{})
		loadRelease := make(chan struct{})
		loadDone := make(chan struct{})
		go func() {
			defer close(loadDone)
			_, lErr := fc.GetOrLoad(ctx, "stale", func(_ context.Context) (Optional[string], Error) {
				close(loadStart)
				<-loadRelease
				return OptionalOf("old-val"), nil
			})
			Expect(lErr).NotTo(HaveOccurred())
		}()
		Eventually(loadStart, time.Second).Should(BeClosed())
		Expect(fc.Delete(ctx, "stale")).NotTo(HaveOccurred())
		close(loadRelease)
		Eventually(loadDone, time.Second).Should(BeClosed())
		optStale, err := fc.Get(ctx, "stale")
		Expect(err).NotTo(HaveOccurred())
		Expect(optStale.IsEmpty()).To(BeTrue())

		// Re-check L1 inside GetOrLoad's flights.Do closure when L1 is populated right after fast-path miss
		var racedCache Cache[string, string]
		racedListener := &onMissPopulateListener{
			onMiss: func(evCtx context.Context, key string) {
				if key == "race-l1" {
					Expect(racedCache.Set(evCtx, key, "raced-in")).NotTo(HaveOccurred())
				}
			},
		}
		racedCfg := DefaultCacheConfig()
		racedCfg.JanitorInterval = 0
		racedCache, err = NewCache[string, string]("race-l1-recheck", WithConfig[string, string](racedCfg), WithEventListeners[string, string](racedListener))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(racedCache.Close()).NotTo(HaveOccurred()) }()
		loaderCalled := false
		optRaced, err := racedCache.GetOrLoad(ctx, "race-l1", func(context.Context) (Optional[string], Error) {
			loaderCalled = true
			return OptionalOf("from-loader"), nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(loaderCalled).To(BeFalse())
		Expect(optRaced.OrElse("")).To(Equal("raced-in"))

		// backfillL1 deterministically clamps both TTL and TTI to reported L2 deadline
		tc := fc.(*TieredCache[string, string])
		Expect(fc.Clear(ctx)).NotTo(HaveOccurred())
		gen, err := fenceL2.GetGeneration(ctx, tc.genKey())
		Expect(err).NotTo(HaveOccurred())
		rawEnv, err := tc.encodeL2Envelope("from-l2", false)
		Expect(err).NotTo(HaveOccurred())
		Expect(fenceL2.Set(ctx, tc.formatL2Key(gen, "clamped"), rawEnv, 2*time.Second)).NotTo(HaveOccurred())
		optClamped, err := fc.Get(ctx, "clamped")
		Expect(err).NotTo(HaveOccurred())
		Expect(optClamped.OrElse("")).To(Equal("from-l2"))
		clk.Advance(2 * time.Second)
		optExpired, err := fc.Get(ctx, "clamped")
		Expect(err).NotTo(HaveOccurred())
		Expect(optExpired.IsEmpty()).To(BeTrue())

		// Deterministic ttlDeadline clamping when maxDeadline < ttl (independent of random jitter sign)
		tc.putL1(ctx, "clamp-det", "clamp-det", "v", false, EntryOptions{TTL: 10 * time.Second, HasTTL: true, TTI: 10 * time.Second, HasTTI: true}, clk.Now(), clk.Now().Add(time.Second), nil)
		clk.Advance(time.Second)
		optClampDet, err := fc.Get(ctx, "clamp-det")
		Expect(err).NotTo(HaveOccurred())
		Expect(optClampDet.IsEmpty()).To(BeTrue())

		// L2 backfill fenced by concurrent Delete
		hookL2 := &hookableL2Store{FakeL2Store: cachetesting.NewFakeL2Store("hook-l2", clk)}
		hookCfg := DefaultCacheConfig()
		hookCfg.JanitorInterval = 0
		hookCfg.L2.GenRefreshTTL = time.Second
		hc, err := NewCache[string, string]("hook-cache", WithConfig[string, string](hookCfg), WithL2Store[string, string](hookL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(hc.Close()).NotTo(HaveOccurred()) }()

		Expect(hc.Set(ctx, "race-k", "v1")).NotTo(HaveOccurred())
		// Evict L1 only so next Get hits L2
		hc.(*TieredCache[string, string]).l1.delete("race-k", "race-k")

		getEntered := make(chan struct{})
		getProceed := make(chan struct{})
		hookL2.onGet = func() {
			close(getEntered)
			<-getProceed
		}
		getDone := make(chan struct{})
		go func() {
			defer close(getDone)
			_, gErr := hc.Get(ctx, "race-k")
			Expect(gErr).NotTo(HaveOccurred())
		}()
		Eventually(getEntered, time.Second).Should(BeClosed())
		Expect(hc.Delete(ctx, "race-k")).NotTo(HaveOccurred())
		close(getProceed)
		Eventually(getDone, time.Second).Should(BeClosed())
		hookL2.onGet = nil
		// L1 must NOT have been repopulated by the stale L2 backfill!
		optAfterDel, err := hc.Get(ctx, "race-k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optAfterDel.IsEmpty()).To(BeTrue())

		// 3. currentGeneration race with Clear and remote CLEAR does not overwrite newer generation
		clk.Advance(5 * time.Second) // expire genFetchedAt
		genEntered := make(chan struct{})
		genProceed := make(chan struct{})
		var genCalls atomic.Int32
		hookL2.onGetGen = func() {
			if genCalls.Add(1) == 1 {
				close(genEntered)
				<-genProceed
			}
		}
		genResult := make(chan uint64, 1)
		go func() {
			g, gErr := hc.(*TieredCache[string, string]).currentGeneration(ctx)
			Expect(gErr).NotTo(HaveOccurred())
			genResult <- g
		}()
		Eventually(genEntered, time.Second).Should(BeClosed())
		Expect(hc.Clear(ctx)).NotTo(HaveOccurred()) // bumps gen to 1 and sets genFetchedAt
		close(genProceed)
		var gOut uint64
		Eventually(genResult, time.Second).Should(Receive(&gOut))
		Expect(gOut).To(Equal(uint64(1)))

		// Remote CLEAR invalidates genFetchedAt while GetGeneration is in flight -> retries cleanly
		clk.Advance(5 * time.Second)
		genEntered2 := make(chan struct{})
		genProceed2 := make(chan struct{})
		genCalls.Store(0)
		hookL2.onGetGen = func() {
			if genCalls.Add(1) == 1 {
				close(genEntered2)
				<-genProceed2
			}
		}
		genResult2 := make(chan uint64, 1)
		go func() {
			g, gErr := hc.(*TieredCache[string, string]).currentGeneration(ctx)
			Expect(gErr).NotTo(HaveOccurred())
			genResult2 <- g
		}()
		Eventually(genEntered2, time.Second).Should(BeClosed())
		Expect(hc.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "hook-cache",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		close(genProceed2)
		Eventually(genResult2, time.Second).Should(Receive(&gOut))
		Expect(gOut).To(Equal(uint64(1)))
		hookL2.onGetGen = nil

		// 4. Write-behind in-flight SetMany barrier prevents Delete / Clear / remote DELETE from losing to drained writes
		wbHookL2 := &hookableL2Store{FakeL2Store: cachetesting.NewFakeL2Store("wb-hook", clk)}
		wbCfg := DefaultCacheConfig()
		wbCfg.JanitorInterval = 0
		wbCfg.WriteMode = WriteModes.WRITE_BEHIND
		wbCfg.WriteBehind = WriteBehindConfig{BufferSize: 8, BatchSize: 1, FlushInterval: time.Hour}
		wbCache, err := NewCache[string, string]("wb-barrier", WithConfig[string, string](wbCfg), WithL2Store[string, string](wbHookL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(wbCache.Close()).NotTo(HaveOccurred()) }()

		setManyEntered := make(chan struct{})
		setManyProceed := make(chan struct{})
		wbHookL2.onSetMany = func() {
			close(setManyEntered)
			<-setManyProceed
		}
		Expect(wbCache.Set(ctx, "wb-k", "v1")).NotTo(HaveOccurred())
		Eventually(setManyEntered, time.Second).Should(BeClosed())

		// Delete must wait for in-flight SetMany before executing l2.Delete so wb-k is NOT resurrected!
		delDone := make(chan Error, 1)
		go func() {
			delDone <- wbCache.Delete(ctx, "wb-k")
		}()
		Consistently(delDone, 25*time.Millisecond).ShouldNot(Receive())
		close(setManyProceed)
		Eventually(delDone, time.Second).Should(Receive(BeNil()))

		// Confirm L2 has NO wb-k after both finish
		wbHookL2.onSetMany = nil
		optWB, err := wbCache.Get(ctx, "wb-k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optWB.IsEmpty()).To(BeTrue())

		// Clear also waits for in-flight SetMany via CancelAll
		setManyEntered2 := make(chan struct{})
		setManyProceed2 := make(chan struct{})
		wbHookL2.onSetMany = func() {
			close(setManyEntered2)
			<-setManyProceed2
		}
		Expect(wbCache.Set(ctx, "wb-k2", "v2")).NotTo(HaveOccurred())
		Eventually(setManyEntered2, time.Second).Should(BeClosed())
		clearDone := make(chan Error, 1)
		go func() {
			clearDone <- wbCache.Clear(ctx)
		}()
		Consistently(clearDone, 25*time.Millisecond).ShouldNot(Receive())
		close(setManyProceed2)
		Eventually(clearDone, time.Second).Should(Receive(BeNil()))
		wbHookL2.onSetMany = nil

		// Remote DELETE with canceled ctx while SetMany is in flight returns context error
		setManyEntered3 := make(chan struct{})
		setManyProceed3 := make(chan struct{})
		wbHookL2.onSetMany = func() {
			close(setManyEntered3)
			<-setManyProceed3
		}
		Expect(wbCache.Set(ctx, "wb-ctx", "v3")).NotTo(HaveOccurred())
		Eventually(setManyEntered3, time.Second).Should(BeClosed())

		canceledCtx, cancelNow := context.WithCancel(ctx)
		cancelNow()
		Expect(wbCache.Delete(canceledCtx, "wb-ctx")).To(HaveOccurred())
		Expect(wbCache.Clear(canceledCtx)).To(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(canceledCtx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.DELETE,
			Reason:     InvalidationReasons.DELETE,
			Keys:       []string{"wb-ctx"},
		})).To(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(canceledCtx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).To(HaveOccurred())
		close(setManyProceed3)
		wbHookL2.onSetMany = nil

		// Remote EVICTION / EXPIRED / WRITE events do NOT cancel queued local write-behind entries,
		// and mismatched KeyPrefix events are ignored.
		Expect(wbCache.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			KeyPrefix:  "wrong:prefix",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.DELETE,
			Reason:     InvalidationReasons.DELETE,
			Keys:       []string{"wb-k2"},
		})).NotTo(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.DELETE,
			Reason:     InvalidationReasons.EVICTION,
			Keys:       []string{"wb-k2"},
		})).NotTo(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.DELETE,
			Reason:     InvalidationReasons.WRITE,
			Keys:       []string{"wb-k2"},
		})).NotTo(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.DELETE,
			Reason:     InvalidationReasons.DELETE,
			Keys:       []string{"wb-k2"},
		})).NotTo(HaveOccurred())
		Expect(wbCache.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "wb-barrier",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())

		// Synchronous bus flush notification releases in-flight state before notifying peers (no deadlock!)
		syncBus := cachetesting.NewRecordingInvalidationBus(true)
		syncL2 := cachetesting.NewFakeL2Store("sync-wb", clk)
		syncCfg := DefaultCacheConfig()
		syncCfg.JanitorInterval = 0
		syncCfg.WriteMode = WriteModes.WRITE_BEHIND
		syncCfg.WriteBehind = WriteBehindConfig{BufferSize: 4, BatchSize: 1, FlushInterval: time.Hour}
		peerA, err := NewCache[string, string]("sync-cache", WithConfig[string, string](syncCfg), WithL2Store[string, string](syncL2), WithInvalidationBus[string, string](syncBus), WithInstanceID[string, string]("peer-a"), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		peerB, err := NewCache[string, string]("sync-cache", WithConfig[string, string](syncCfg), WithL2Store[string, string](syncL2), WithInvalidationBus[string, string](syncBus), WithInstanceID[string, string]("peer-b"), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		Expect(syncBus.Subscribe(peerA.ApplyRemoteInvalidation)).NotTo(HaveOccurred())
		Expect(syncBus.Subscribe(peerB.ApplyRemoteInvalidation)).NotTo(HaveOccurred())
		Expect(peerA.Set(ctx, "shared", "from-a")).NotTo(HaveOccurred())
		Expect(peerB.Set(ctx, "shared", "from-b")).NotTo(HaveOccurred())
		Expect(peerA.Close()).NotTo(HaveOccurred())
		Expect(peerB.Close()).NotTo(HaveOccurred())

		// L2 key prefix + name delimiter aliasing prevention: ("a:b", "c") != ("a", "b:c")
		aliasA, err := NewCache[string, string]("c", WithKeyPrefix[string, string]("a:b"))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(aliasA.Close()).NotTo(HaveOccurred()) }()
		aliasB, err := NewCache[string, string]("b:c", WithKeyPrefix[string, string]("a"))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(aliasB.Close()).NotTo(HaveOccurred()) }()
		Expect(aliasA.(*TieredCache[string, string]).genKey()).NotTo(Equal(aliasB.(*TieredCache[string, string]).genKey()))
		Expect(aliasA.(*TieredCache[string, string]).formatL2Key(0, "k")).NotTo(Equal(aliasB.(*TieredCache[string, string]).formatL2Key(0, "k")))

		// Delete refreshes L2 generation directly even when local GenRefreshTTL has not expired
		sharedL2 := cachetesting.NewFakeL2Store("del-gen", clk)
		delCfg := DefaultCacheConfig()
		delCfg.JanitorInterval = 0
		delCfg.L2.GenRefreshTTL = time.Hour
		nodeA, err := NewCache[string, string]("shared", WithConfig[string, string](delCfg), WithL2Store[string, string](sharedL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(nodeA.Close()).NotTo(HaveOccurred()) }()
		nodeB, err := NewCache[string, string]("shared", WithConfig[string, string](delCfg), WithL2Store[string, string](sharedL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(nodeB.Close()).NotTo(HaveOccurred()) }()

		Expect(nodeA.Set(ctx, "k", "v1")).NotTo(HaveOccurred()) // caches gen=0 on nodeA
		Expect(nodeB.Clear(ctx)).NotTo(HaveOccurred())          // bumps L2 gen to 1
		Expect(nodeB.Set(ctx, "k", "v2")).NotTo(HaveOccurred()) // writes g1:k
		Expect(nodeA.Delete(ctx, "k")).NotTo(HaveOccurred())    // refreshes gen to 1 and deletes g1:k!
		nodeB.(*TieredCache[string, string]).l1.delete("k", "k")
		optAfterFreshDel, err := nodeB.Get(ctx, "k")
		Expect(err).NotTo(HaveOccurred())
		Expect(optAfterFreshDel.IsEmpty()).To(BeTrue())

		// Concurrent fetchAndInstallGeneration respects fetch-start tickets (older fetch does not overwrite newer)
		ticketL2 := &hookableL2Store{FakeL2Store: cachetesting.NewFakeL2Store("ticket-l2", clk)}
		ticketCfg := DefaultCacheConfig()
		ticketCfg.JanitorInterval = 0
		ticketCache, err := NewCache[string, string]("ticket-cache", WithConfig[string, string](ticketCfg), WithL2Store[string, string](ticketL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(ticketCache.Close()).NotTo(HaveOccurred()) }()
		ticketTC := ticketCache.(*TieredCache[string, string])

		firstFetchStarted := make(chan struct{})
		firstFetchRelease := make(chan struct{})
		var fetchNum atomic.Int32
		ticketL2.onGetGen = func() {
			if fetchNum.Add(1) == 1 {
				close(firstFetchStarted)
				<-firstFetchRelease
			}
		}
		firstOut := make(chan uint64, 1)
		go func() {
			g, gErr := ticketTC.fetchAndInstallGeneration(ctx)
			Expect(gErr).NotTo(HaveOccurred())
			firstOut <- g
		}()
		Eventually(firstFetchStarted, time.Second).Should(BeClosed())
		_, err = ticketL2.BumpGeneration(ctx, ticketTC.genKey())
		Expect(err).NotTo(HaveOccurred())
		gNew, err := ticketTC.fetchAndInstallGeneration(ctx)
		Expect(err).NotTo(HaveOccurred())
		Expect(gNew).To(Equal(uint64(1)))
		close(firstFetchRelease)
		var gOldResult uint64
		Eventually(firstOut, time.Second).Should(Receive(&gOldResult))
		Expect(gOldResult).To(Equal(uint64(1)))
		ticketL2.onGetGen = nil

		// Clear respects ctx cancellation while waiting on the clearGate serialization semaphore
		bumpEntered := make(chan struct{})
		bumpRelease := make(chan struct{})
		ticketL2.onBumpGen = func() {
			close(bumpEntered)
			<-bumpRelease
		}
		clear1Done := make(chan Error, 1)
		go func() {
			clear1Done <- ticketCache.Clear(ctx)
		}()
		Eventually(bumpEntered, time.Second).Should(BeClosed())
		cancelClearCtx, cancelClear := context.WithCancel(ctx)
		cancelClear()
		Expect(ticketCache.Clear(cancelClearCtx)).To(HaveOccurred())
		close(bumpRelease)
		Eventually(clear1Done, time.Second).Should(Receive(BeNil()))
		ticketL2.onBumpGen = nil

		// Exercise negative SetMany / Set with write-behind and clone error after flights.Do
		negL2 := cachetesting.NewFakeL2Store("neg-wb", clk)
		negCfg := DefaultCacheConfig()
		negCfg.JanitorInterval = 0
		negCfg.WriteMode = WriteModes.WRITE_BEHIND
		negCfg.WriteBehind = WriteBehindConfig{BufferSize: 4, BatchSize: 4, FlushInterval: time.Hour}
		negCfg.NegativeCache.Enabled = true
		negCache, err := NewCache[string, string]("neg-wb", WithConfig[string, string](negCfg), WithL2Store[string, string](negL2), WithClock[string, string](clk))
		Expect(err).NotTo(HaveOccurred())
		_, err = negCache.GetOrLoad(ctx, "absent", func(context.Context) (Optional[string], Error) {
			return OptionalEmpty[string](), nil
		})
		Expect(err).NotTo(HaveOccurred())
		Expect(negCache.Close()).NotTo(HaveOccurred())
	})
})

type onMissPopulateListener struct {
	NoopCacheEventListener
	onMiss func(context.Context, string)
}

func (l *onMissPopulateListener) OnMiss(ctx context.Context, ev *CacheEvent) {
	if ev.Tier == CacheTiers.L1 && l.onMiss != nil {
		l.onMiss(ctx, ev.Key)
	}
}

type hookableL2Store struct {
	*cachetesting.FakeL2Store
	onGet     func()
	onGetGen  func()
	onBumpGen func()
	onSetMany func()
}

func (h *hookableL2Store) Get(ctx context.Context, key string) (Optional[L2Entry], Error) {
	res, err := h.FakeL2Store.Get(ctx, key)
	if h.onGet != nil {
		h.onGet()
	}
	return res, err
}

func (h *hookableL2Store) GetGeneration(ctx context.Context, key string) (uint64, Error) {
	if h.onGetGen != nil {
		h.onGetGen()
	}
	return h.FakeL2Store.GetGeneration(ctx, key)
}

func (h *hookableL2Store) BumpGeneration(ctx context.Context, key string) (uint64, Error) {
	if h.onBumpGen != nil {
		h.onBumpGen()
	}
	return h.FakeL2Store.BumpGeneration(ctx, key)
}

func (h *hookableL2Store) SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error {
	if h.onSetMany != nil {
		h.onSetMany()
	}
	return h.FakeL2Store.SetMany(ctx, entries, ttl)
}

type fakeEngine struct {
	store L2Store
}

func (e fakeEngine) Store(_ string) (L2Store, Error) { return e.store, nil }
