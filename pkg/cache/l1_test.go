package cache

import (
	"context"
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
	secret     CacheRef[string, string] `@:"Inject,Cache{,users}"`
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
		l1.set(&l1Entry[string, string]{key: "a", encodedKey: "a", cost: 1}, clk.Now())
		l1.set(&l1Entry[string, string]{key: "b", encodedKey: "b", cost: 1}, clk.Now())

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
		time.Sleep(35 * time.Millisecond) // let ticker flush and hit onError
		Expect(wbc.Stats().L2Errors).To(BeNumerically(">=", 1))
		Expect(wbc.Set(ctx, "b", "2")).NotTo(HaveOccurred())
		Expect(wbc.Clear(ctx)).NotTo(HaveOccurred()) // exercises CancelAll
		wbQueue := wbc.(*TieredCache[string, string]).wb
		Expect(wbc.Close()).NotTo(HaveOccurred())
		wbQueue.Close()                                // idempotent close
		wbQueue.Enqueue("after-close", []byte("x"), 0) // enqueue after close is ignored

		// Deterministic write-behind flushCh trigger (BatchSize=1, FlushInterval=1h)
		l2Flush := cachetesting.NewFakeL2Store("l2-flush", clk)
		wbFlush := newWriteBehindQueue(l2Flush, WriteBehindConfig{BufferSize: 4, BatchSize: 1, FlushInterval: time.Hour}, nil)
		wbFlush.Enqueue("f1", []byte("1"), 0)
		Eventually(func() int {
			_, sets, _ := l2Flush.CallCounts()
			return sets
		}, time.Second, time.Millisecond).Should(Equal(1))
		wbFlush.Close()

		// Deterministic write-behind buffer saturation eviction (maxBuffer=2, batchSize=10)
		wbSat := newWriteBehindQueue(l2, WriteBehindConfig{BufferSize: 2, BatchSize: 10, FlushInterval: time.Hour}, nil)
		wbSat.Enqueue("s1", []byte("1"), 0)
		wbSat.Enqueue("s2", []byte("2"), 0)
		wbSat.Enqueue("s3", []byte("3"), 0) // evicts s1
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
			Bad CacheRef[int, int] `@:"Cache{users}"`
		}
		Expect(BindCacheRefs(&mismatchRefSvc{}, base)).To(HaveOccurred())
	})
})

type fakeEngine struct {
	store L2Store
}

func (e fakeEngine) Store(_ string) (L2Store, Error) { return e.store, nil }
