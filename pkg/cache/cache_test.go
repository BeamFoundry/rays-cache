package cache_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	"github.com/BeamFoundry/rays-cache/pkg/codec"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/eviction"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	raystesting "github.com/BeamFoundry/rays/pkg/testing"
)

func TestCache(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Cache Suite")
}

type sampleEntity struct {
	Updated time.Time
	Iface   any
	Next    *sampleEntity
	Meta    map[string]int
	Name    string
	secret  string
	Tags    []string
	Fixed   [2]int
}

type selfCopier struct {
	Val string
	Err bool
}

func (s selfCopier) Copy(v selfCopier) (selfCopier, Error) {
	if s.Err {
		return selfCopier{}, NewCacheError(CacheErrorName, "copy fail")
	}
	return selfCopier{Val: v.Val + "_copied"}, nil
}

type fakeL2Engine struct {
	store L2Store
	err   Error
}

func (e fakeL2Engine) Store(_ string) (L2Store, Error) {
	if e.err != nil {
		return nil, e.err
	}
	return e.store, nil
}

type stubUntypedCache struct {
	clearErr Error
	closeErr Error
	remErr   Error
	name     string
}

func (s *stubUntypedCache) Name() string                                   { return s.name }
func (s *stubUntypedCache) Clear(context.Context) Error                    { return s.clearErr }
func (s *stubUntypedCache) DeleteEncoded(context.Context, ...string) Error { return nil }
func (s *stubUntypedCache) ApplyRemoteInvalidation(context.Context, *InvalidationEvent) Error {
	return s.remErr
}
func (s *stubUntypedCache) Stats() CacheStatsSnapshot { return CacheStatsSnapshot{} }
func (s *stubUntypedCache) Close() Error              { return s.closeErr }

type sampleService struct {
	Service
	cache.CacheRefs
	Users     cache.CacheRef[string, string] `@:"Cache{Name=users}"`
	Custom    cache.CacheRef[string, string] `@:"Cache{Name=custom,TTL=1m,TTI=10s,L1Only=true}"`
	BareL1    cache.CacheRef[string, string] `@:"Cache{Name=bareL1,L1Only}"`
	Implicit  cache.CacheRef[string, string] `@:"Cache"`
	OtherTag  cache.CacheRef[string, string] `@:"Inject"`
	NonBinder string                         `@:"Cache{Skip,CacheNil=true}"`
	Untagged  string
}

var _ = Describe("Tiered Cache, L1, Singleflight, WriteBehind, Clone, and Manager", func() {
	Describe("L1 Core, Expiration, Capacity, Cost, Sharding, and Janitor", func() {
		It("handles basic Set/Get/Delete/Clear, TTL, TTI, jitter, cost eviction, and janitor sweep", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})
			listener := &cachetesting.RecordingEventListener{}

			cfg := DefaultCacheConfig()
			cfg.MaxEntries = 3
			cfg.MaxCost = 10
			cfg.TTL = 10 * time.Second
			cfg.TTI = 4 * time.Second
			cfg.TTLJitter = 0.0
			cfg.JanitorInterval = 5 * time.Millisecond

			c, err := cache.NewCache[string, string](
				"l1test",
				WithConfig[string, string](cfg),
				WithClock[string, string](clk),
				WithWeigher[string, string](WeigherFunc[string, string](func(_, v string) int64 { return int64(len(v)) })),
				WithEventListeners[string, string](listener),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c.Close()).NotTo(HaveOccurred()) }()
			Expect(c.Name()).To(Equal("l1test"))

			// Miss
			v, err := c.Get(ctx, "missing")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.IsEmpty()).To(BeTrue())

			// Oversized single item (cost > maxCost) is skipped and evicts previous value if present
			Expect(c.Set(ctx, "a", "1234")).NotTo(HaveOccurred())
			Expect(c.Set(ctx, "a", "01234567890")).NotTo(HaveOccurred())
			v, err = c.Get(ctx, "a")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.IsEmpty()).To(BeTrue())

			// Set & TTI refresh
			Expect(c.Set(ctx, "k1", "aaaa")).NotTo(HaveOccurred()) // cost 4, expiry t+4s
			clk.Advance(3 * time.Second)
			v, err = c.Get(ctx, "k1") // refreshes TTI -> t+7s
			Expect(err).NotTo(HaveOccurred())
			Expect(v.OrElse("")).To(Equal("aaaa"))

			clk.Advance(3 * time.Second) // t+6s, still alive due to TTI
			v, err = c.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.IsPresent()).To(BeTrue())

			// Advance past TTI -> lazy expiration on Get
			clk.Advance(5 * time.Second)
			v, err = c.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.IsEmpty()).To(BeTrue())

			// Cost eviction + update existing key
			Expect(c.Set(ctx, "x", "12345", WithTTI(0), WithTTL(10*time.Second))).NotTo(HaveOccurred())
			Expect(c.Set(ctx, "x", "123456", WithTTI(0), WithTTL(10*time.Second))).NotTo(HaveOccurred()) // update
			Expect(c.Set(ctx, "y", "123456", WithTTI(0), WithTTL(10*time.Second))).NotTo(HaveOccurred()) // total 12 > 10 -> evicts x
			Expect(c.Stats().Evictions).To(BeNumerically(">=", 1))

			// Janitor sweep removes expired items automatically
			Expect(c.Set(ctx, "exp", "12", WithTTL(2*time.Second), WithTTI(0))).NotTo(HaveOccurred())
			clk.Advance(5 * time.Second)
			Eventually(func() int64 {
				return c.Stats().Expirations
			}, time.Second, 5*time.Millisecond).Should(BeNumerically(">=", 2))

			// Explicit DeleteEncoded & Clear
			Expect(c.Set(ctx, "d1", "12", WithCost(2))).NotTo(HaveOccurred())
			Expect(c.DeleteEncoded(ctx)).NotTo(HaveOccurred())
			Expect(c.DeleteEncoded(ctx, "d1", "missing")).NotTo(HaveOccurred())
			Expect(c.Delete(ctx, "missing")).NotTo(HaveOccurred())
			Expect(c.Clear(ctx)).NotTo(HaveOccurred())
			Expect(c.Stats().Entries).To(Equal(int64(0)))

			// Closing rejects subsequent ops
			Expect(c.Close()).NotTo(HaveOccurred())
			Expect(c.Close()).NotTo(HaveOccurred()) // idempotent
			_, err = c.Get(ctx, "k1")
			Expect(err).To(HaveOccurred())
			Expect(c.Set(ctx, "k1", "v")).To(HaveOccurred())
			_, err = c.GetOrLoad(ctx, "k1", func(context.Context) (Optional[string], Error) { return OptionalEmpty[string](), nil })
			Expect(err).To(HaveOccurred())
			Expect(c.Delete(ctx, "k1")).To(HaveOccurred())
			Expect(c.DeleteEncoded(ctx, "k1")).To(HaveOccurred())
			Expect(c.Clear(ctx)).To(HaveOccurred())
			_, err = c.GetMany(ctx, []string{"k1"})
			Expect(err).To(HaveOccurred())
			Expect(c.SetMany(ctx, map[string]string{"k1": "v"})).To(HaveOccurred())
			Expect(c.DeleteMany(ctx, []string{"k1"})).To(HaveOccurred())
		})

		It("supports sharded L1, custom EvictionPolicy, TTL jitter, and validation errors", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})

			// Validation failures
			_, err := cache.NewCache[string, string]("")
			Expect(err).To(HaveOccurred())

			badCfg := DefaultCacheConfig()
			badCfg.Shards = 0
			_, err = cache.NewCache[string, string]("bad", WithConfig[string, string](badCfg))
			Expect(err).To(HaveOccurred())

			badPol := DefaultCacheConfig()
			badPol.CustomPolicy = "unknown"
			_, err = cache.NewCache[string, string]("badpol", WithConfig[string, string](badPol))
			Expect(err).To(HaveOccurred())

			// Sharded L1 with TTL jitter
			cfg := DefaultCacheConfig()
			cfg.Shards = 4
			cfg.MaxEntries = 8
			cfg.TTL = 10 * time.Second
			cfg.TTLJitter = 0.2
			cfg.JanitorInterval = 0

			c, err := cache.NewCache[string, int](
				"sharded",
				nil,
				WithConfig[string, int](cfg),
				WithClock[string, int](clk),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c.Close()).NotTo(HaveOccurred()) }()

			for i := range 12 {
				Expect(c.Set(ctx, string(rune('a'+i)), i)).NotTo(HaveOccurred())
			}
			Expect(c.Stats().Entries).To(BeNumerically("<=", 8))

			// Custom injected policy forces single shard cleanly
			c2, err := cache.NewCache[string, int](
				"custom-pol",
				WithConfig[string, int](cfg),
				WithEvictionPolicy[string, int](eviction.NewLRU[string](4)),
				WithClock[string, int](clk),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c2.Close()).NotTo(HaveOccurred()) }()
			Expect(c2.Set(ctx, "a", 1)).NotTo(HaveOccurred())
			v, err := c2.Get(ctx, "a")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.OrElse(0)).To(Equal(1))
		})
	})

	Describe("Singleflight GetOrLoad and Negative Caching", func() {
		It("coalesces concurrent misses, handles waiter cancellation, recovers panics, and caches misses", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})

			cfg := DefaultCacheConfig()
			cfg.JanitorInterval = 0
			cfg.NegativeCache.Enabled = true
			cfg.NegativeCache.TTL = 5 * time.Second

			c, err := cache.NewCache[string, string](
				"sf",
				WithConfig[string, string](cfg),
				WithClock[string, string](clk),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c.Close()).NotTo(HaveOccurred()) }()

			// Nil loader rejected
			_, err = c.GetOrLoad(ctx, "k", nil)
			Expect(err).To(HaveOccurred())

			// Concurrent misses coalesce into 1 loader call
			var calls atomic.Int32
			started := make(chan struct{})
			release := make(chan struct{})
			var wg sync.WaitGroup
			results := make([]string, 4)

			for i := range 4 {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					val, lErr := c.GetOrLoad(ctx, "hot", func(_ context.Context) (Optional[string], Error) {
						if calls.Add(1) == 1 {
							close(started)
						}
						<-release
						return OptionalOf("value"), nil
					})
					Expect(lErr).NotTo(HaveOccurred())
					results[idx] = val.OrElse("")
				}(i)
			}
			<-started
			// Waiter with canceled context returns early without aborting shared load
			cancelCtx, cancel := context.WithCancel(ctx)
			cancel()
			_, cErr := c.GetOrLoad(cancelCtx, "hot", func(_ context.Context) (Optional[string], Error) {
				return OptionalOf("never"), nil
			})
			Expect(cErr).To(HaveOccurred())

			close(release)
			wg.Wait()
			Expect(calls.Load()).To(Equal(int32(1)))
			for _, r := range results {
				Expect(r).To(Equal("value"))
			}

			// First caller cancellation on a fresh key (synchronized without fixed sleeps)
			cancelFirst, cancelFn := context.WithCancel(ctx)
			loaderReady := make(chan struct{})
			release2 := make(chan struct{})
			cancelReturned := make(chan Error, 1)
			go func() {
				_, cErr := c.GetOrLoad(cancelFirst, "cancel-first", func(_ context.Context) (Optional[string], Error) {
					close(loaderReady)
					<-release2
					return OptionalOf("late"), nil
				})
				cancelReturned <- cErr
			}()
			Eventually(loaderReady, time.Second).Should(BeClosed())
			cancelFn()
			Eventually(cancelReturned, time.Second).Should(Receive(&err))
			Expect(err).To(HaveOccurred())
			close(release2)

			// Loader panic recovery (string panic and Rays Error panic)
			_, err = c.GetOrLoad(ctx, "panic-str", func(_ context.Context) (Optional[string], Error) {
				panic("kaboom")
			})
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal("PanicError"))

			_, err = c.GetOrLoad(ctx, "panic-err", func(_ context.Context) (Optional[string], Error) {
				panic(NewCacheError("CustomPanic", "boom"))
			})
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal("CustomPanic"))

			// Loader error is NOT negatively cached
			var errCalls atomic.Int32
			for range 2 {
				_, err = c.GetOrLoad(ctx, "errkey", func(_ context.Context) (Optional[string], Error) {
					errCalls.Add(1)
					return OptionalEmpty[string](), NewCacheError(CacheErrorName, "db down")
				})
				Expect(err).To(HaveOccurred())
			}
			Expect(errCalls.Load()).To(Equal(int32(2)))

			// Negative miss IS cached until NegativeCache.TTL expires
			var missCalls atomic.Int32
			for range 3 {
				opt, mErr := c.GetOrLoad(ctx, "absent", func(_ context.Context) (Optional[string], Error) {
					missCalls.Add(1)
					return OptionalEmpty[string](), nil
				})
				Expect(mErr).NotTo(HaveOccurred())
				Expect(opt.IsEmpty()).To(BeTrue())
			}
			Expect(missCalls.Load()).To(Equal(int32(1)))

			// Advance past negative TTL -> loader runs again
			clk.Advance(6 * time.Second)
			opt, err := c.GetOrLoad(ctx, "absent", func(_ context.Context) (Optional[string], Error) {
				missCalls.Add(1)
				return OptionalOf("now-present"), nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.OrElse("")).To(Equal("now-present"))
			Expect(missCalls.Load()).To(Equal(int32(2)))
		})
	})

	Describe("Value Cloning (NONE, AUTO, DEEP_COPY, CODEC)", func() {
		It("isolates pointers, cycles, slices, maps, arrays, interfaces, and unexported fields", func() {
			ctx := context.Background()

			cfg := DefaultCacheConfig()
			cfg.JanitorInterval = 0
			cfg.CloneMode = CloneModes.DEEP_COPY

			c, err := cache.NewCache[string, *sampleEntity]("clone", WithConfig[string, *sampleEntity](cfg))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(c.Close()).NotTo(HaveOccurred()) }()

			root := &sampleEntity{
				Name:    "orig",
				Updated: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
				Tags:    []string{"a", "b"},
				Meta:    map[string]int{"x": 1},
				Fixed:   [2]int{10, 20},
				Iface:   "iface-val",
				secret:  "hidden",
			}
			root.Next = root // self-cycle

			Expect(c.Set(ctx, "e1", root)).NotTo(HaveOccurred())
			root.Name = "mutated-outside"
			root.Tags[0] = "Z"
			root.Meta["x"] = 99

			got, err := c.Get(ctx, "e1")
			Expect(err).NotTo(HaveOccurred())
			ent, ok := got.Get()
			Expect(ok).To(BeTrue())
			Expect(ent.Name).To(Equal("orig"))
			Expect(ent.Tags).To(Equal([]string{"a", "b"}))
			Expect(ent.Meta["x"]).To(Equal(1))
			Expect(ent.Next).To(BeIdenticalTo(ent))
			Expect(ent.secret).To(Equal("hidden"))

			// Nil pointer / nil slice / nil map / nil interface
			Expect(c.Set(ctx, "nilent", &sampleEntity{})).NotTo(HaveOccurred())
			got, err = c.Get(ctx, "nilent")
			Expect(err).NotTo(HaveOccurred())
			Expect(got.IsPresent()).To(BeTrue())

			// AUTO mode with Copier[V] self-implementation + custom Copier + failure
			autoCfg := DefaultCacheConfig()
			autoCfg.JanitorInterval = 0
			autoCfg.CloneMode = CloneModes.AUTO
			sc, err := cache.NewCache[string, selfCopier]("selfcopy", WithConfig[string, selfCopier](autoCfg))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(sc.Close()).NotTo(HaveOccurred()) }()

			Expect(sc.Set(ctx, "k", selfCopier{Val: "hi"})).NotTo(HaveOccurred())
			gotSC, err := sc.Get(ctx, "k")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotSC.OrElse(selfCopier{}).Val).To(Equal("hi_copied_copied"))

			Expect(sc.Set(ctx, "bad", selfCopier{Err: true})).To(HaveOccurred())

			// Custom Copier option
			sc2, err := cache.NewCache[string, string](
				"customcopy",
				WithConfig[string, string](autoCfg),
				WithCopier[string, string](CopierFunc[string](func(v string) (string, Error) { return v + "!", nil })),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(sc2.Close()).NotTo(HaveOccurred()) }()
			Expect(sc2.Set(ctx, "k", "a")).NotTo(HaveOccurred())
			v2, err := sc2.Get(ctx, "k")
			Expect(err).NotTo(HaveOccurred())
			Expect(v2.OrElse("")).To(Equal("a!!"))

			// CODEC mode
			codecCfg := DefaultCacheConfig()
			codecCfg.JanitorInterval = 0
			codecCfg.CloneMode = CloneModes.CODEC
			cc, err := cache.NewCache[string, map[string]string]("codeccopy", WithConfig[string, map[string]string](codecCfg))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(cc.Close()).NotTo(HaveOccurred()) }()
			m := map[string]string{"a": "1"}
			Expect(cc.Set(ctx, "m", m)).NotTo(HaveOccurred())
			m["a"] = "2"
			gotM, err := cc.Get(ctx, "m")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotM.OrElse(nil)["a"]).To(Equal("1"))
		})
	})

	Describe("Tiered L1 + L2, Write Modes, Generation Clear, Fail Modes, and InvalidationBus", func() {
		It("backfills L1 capped by remaining L2 TTL, supports bulk ops, generation clear, and remote invalidation", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})
			l2 := cachetesting.NewFakeL2Store("fake:primary", clk)
			bus := cachetesting.NewRecordingInvalidationBus(true)

			cfg := DefaultCacheConfig()
			cfg.JanitorInterval = 0
			cfg.TTL = 10 * time.Minute
			cfg.L2.TTL = 30 * time.Second
			cfg.L2.GenRefreshTTL = 2 * time.Second
			cfg.NegativeCache.Enabled = true
			cfg.NegativeCache.TTL = 10 * time.Second

			// Node A & Node B share L2 and InvalidationBus with distinct InstanceIDs
			nodeA, err := cache.NewCache[string, string](
				"users",
				WithConfig[string, string](cfg),
				WithL2Store[string, string](l2),
				WithClock[string, string](clk),
				WithInvalidationBus[string, string](bus),
				WithInstanceID[string, string]("node-a"),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(nodeA.Close()).NotTo(HaveOccurred()) }()

			nodeB, err := cache.NewCache[string, string](
				"users",
				WithConfig[string, string](cfg),
				WithL2Store[string, string](l2),
				WithClock[string, string](clk),
				WithInvalidationBus[string, string](bus),
				WithInstanceID[string, string]("node-b"),
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(nodeB.Close()).NotTo(HaveOccurred()) }()

			Expect(bus.Subscribe(nodeA.ApplyRemoteInvalidation)).NotTo(HaveOccurred())
			Expect(bus.Subscribe(nodeB.ApplyRemoteInvalidation)).NotTo(HaveOccurred())

			// Write on Node A -> stored in L1(A) and L2 (TTL 30s)
			Expect(nodeA.Set(ctx, "u1", "Alice")).NotTo(HaveOccurred())
			// Advance 20s -> remaining L2 TTL is 10s
			clk.Advance(20 * time.Second)

			// Node B misses L1, hits L2, backfills L1 with capped TTL (10s, NOT 10m!)
			gotB, err := nodeB.Get(ctx, "u1")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotB.OrElse("")).To(Equal("Alice"))
			Expect(nodeB.Stats().L2Hits).To(Equal(int64(1)))

			// Advance 11s -> both L1(B) (capped at 10s) and L2 expired!
			clk.Advance(11 * time.Second)
			gotB, err = nodeB.Get(ctx, "u1")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotB.IsEmpty()).To(BeTrue())

			// Bulk SetMany / GetMany / DeleteMany
			Expect(nodeA.SetMany(ctx, map[string]string{})).NotTo(HaveOccurred())
			Expect(nodeA.SetMany(ctx, map[string]string{"k1": "v1", "k2": "v2"})).NotTo(HaveOccurred())
			gotMany, err := nodeB.GetMany(ctx, []string{})
			Expect(err).NotTo(HaveOccurred())
			Expect(gotMany).To(BeEmpty())

			gotMany, err = nodeB.GetMany(ctx, []string{"k1", "k2", "missing"})
			Expect(err).NotTo(HaveOccurred())
			Expect(gotMany).To(Equal(map[string]string{"k1": "v1", "k2": "v2"}))

			// Node A updates k1 -> bus fans out DELETE to Node B's L1 (self-echo ignored on Node A)
			Expect(nodeA.Set(ctx, "k1", "v1-new")).NotTo(HaveOccurred())
			// Node B reads fresh value from L2
			gotB, err = nodeB.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotB.OrElse("")).To(Equal("v1-new"))

			// DeleteMany removes from L1 & L2
			Expect(nodeA.DeleteMany(ctx, nil)).NotTo(HaveOccurred())
			Expect(nodeA.DeleteMany(ctx, []string{"k1"})).NotTo(HaveOccurred())
			gotB, err = nodeB.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotB.IsEmpty()).To(BeTrue())

			// Clear on Node A bumps L2 generation and fans out CLEAR to Node B (invalidating B's L1 & gen cache)
			Expect(nodeA.Clear(ctx)).NotTo(HaveOccurred())
			gotB, err = nodeB.Get(ctx, "k2")
			Expect(err).NotTo(HaveOccurred())
			Expect(gotB.IsEmpty()).To(BeTrue())

			// Negative caching across L1 + L2
			opt, err := nodeA.GetOrLoad(ctx, "neg", func(context.Context) (Optional[string], Error) {
				return OptionalEmpty[string](), nil
			})
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.IsEmpty()).To(BeTrue())
			// Node B hits negative tombstone in L2 and backfills L1
			opt, err = nodeB.Get(ctx, "neg")
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.IsEmpty()).To(BeTrue())
			Expect(nodeB.Stats().L2Hits).To(BeNumerically(">=", 1))

			// Remote invalidation for another cache name is ignored
			Expect(nodeA.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "other",
				CacheName:  "other-cache",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
		})

		It("supports WRITE_AROUND, WRITE_BEHIND (including delete-resurrection prevention & Close flush), and FAIL_OPEN vs FAIL_CLOSED", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})
			l2 := cachetesting.NewFakeL2Store("fake:primary", clk)

			// WRITE_AROUND skips L1 on Set and deletes stale L1 entry
			waCfg := DefaultCacheConfig()
			waCfg.JanitorInterval = 0
			waCfg.WriteMode = WriteModes.WRITE_AROUND
			wa, err := cache.NewCache[string, string]("wa", WithConfig[string, string](waCfg), WithL2Store[string, string](l2), WithClock[string, string](clk))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(wa.Close()).NotTo(HaveOccurred()) }()

			Expect(wa.Set(ctx, "a", "1")).NotTo(HaveOccurred())
			Expect(wa.Stats().Entries).To(Equal(int64(0))) // not in L1
			v, err := wa.Get(ctx, "a")                     // read from L2 backfills L1
			Expect(err).NotTo(HaveOccurred())
			Expect(v.OrElse("")).To(Equal("1"))
			Expect(wa.SetMany(ctx, map[string]string{"a": "2"})).NotTo(HaveOccurred())
			Expect(wa.Stats().Entries).To(Equal(int64(0))) // deleted from L1

			// WRITE_BEHIND buffers sets, prevents delete resurrection, and flushes on Close
			wbCfg := DefaultCacheConfig()
			wbCfg.JanitorInterval = 0
			wbCfg.WriteMode = WriteModes.WRITE_BEHIND
			wbCfg.WriteBehind = WriteBehindConfig{BufferSize: 2, BatchSize: 2, FlushInterval: 50 * time.Millisecond}
			wb, err := cache.NewCache[string, string]("wb", WithConfig[string, string](wbCfg), WithL2Store[string, string](l2), WithClock[string, string](clk))
			Expect(err).NotTo(HaveOccurred())

			Expect(wb.Set(ctx, "k1", "v1")).NotTo(HaveOccurred())
			Expect(wb.Delete(ctx, "k1")).NotTo(HaveOccurred()) // cancels pending Set before L2 delete
			Expect(wb.Set(ctx, "k2", "v2")).NotTo(HaveOccurred())
			Expect(wb.Set(ctx, "k3", "v3")).NotTo(HaveOccurred())
			Expect(wb.Set(ctx, "k4", "v4")).NotTo(HaveOccurred()) // exceeds bufferSize=2 -> evicts oldest pending
			Expect(wb.SetMany(ctx, map[string]string{"k5": "v5"})).NotTo(HaveOccurred())
			Expect(wb.Close()).NotTo(HaveOccurred()) // flushes remaining to L2

			// Verify k1 was NOT resurrected in L2
			reader, err := cache.NewCache[string, string]("wb", WithConfig[string, string](DefaultCacheConfig()), WithL2Store[string, string](l2), WithClock[string, string](clk))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(reader.Close()).NotTo(HaveOccurred()) }()
			v, err = reader.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.IsEmpty()).To(BeTrue())
			v, err = reader.Get(ctx, "k5")
			Expect(err).NotTo(HaveOccurred())
			Expect(v.OrElse("")).To(Equal("v5"))

			// FAIL_OPEN vs FAIL_CLOSED
			boom := NewCacheError(CacheL2ErrorName, "redis down")
			openCfg := DefaultCacheConfig()
			openCfg.JanitorInterval = 0
			openCfg.L2.GenRefreshTTL = 0
			openCfg.FailMode = FailModes.FAIL_OPEN

			fo, err := cache.NewCache[string, string]("fo", WithConfig[string, string](openCfg), WithL2Store[string, string](l2), WithClock[string, string](clk))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(fo.Close()).NotTo(HaveOccurred()) }()

			l2.SetGetError(boom)
			l2.SetSetError(boom)
			l2.SetDeleteError(boom)
			l2.SetGenError(boom)
			Expect(fo.Set(ctx, "x", "1")).NotTo(HaveOccurred())
			_, err = fo.Get(ctx, "miss")
			Expect(err).NotTo(HaveOccurred())
			_, err = fo.GetMany(ctx, []string{"miss"})
			Expect(err).NotTo(HaveOccurred())
			Expect(fo.SetMany(ctx, map[string]string{"y": "2"})).NotTo(HaveOccurred())
			Expect(fo.Delete(ctx, "x")).NotTo(HaveOccurred())
			Expect(fo.Clear(ctx)).NotTo(HaveOccurred())
			Expect(fo.Stats().L2Errors).To(BeNumerically(">", 0))

			closedCfg := openCfg
			closedCfg.FailMode = FailModes.FAIL_CLOSED
			fc, err := cache.NewCache[string, string]("fc", WithConfig[string, string](closedCfg), WithL2Store[string, string](l2), WithClock[string, string](clk))
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(fc.Close()).NotTo(HaveOccurred()) }()

			Expect(fc.Set(ctx, "x", "1")).To(HaveOccurred())
			_, err = fc.Get(ctx, "miss")
			Expect(err).To(HaveOccurred())
			_, err = fc.GetMany(ctx, []string{"miss"})
			Expect(err).To(HaveOccurred())
			Expect(fc.SetMany(ctx, map[string]string{"y": "2"})).To(HaveOccurred())
			Expect(fc.Delete(ctx, "x")).To(HaveOccurred())
			Expect(fc.Clear(ctx)).To(HaveOccurred())

			// Clear genError but keep get/set/delete errors
			l2.SetGenError(nil)
			Expect(fc.Set(ctx, "x", "1")).To(HaveOccurred())
			_, err = fc.Get(ctx, "miss")
			Expect(err).To(HaveOccurred())
			_, err = fc.GetMany(ctx, []string{"miss"})
			Expect(err).To(HaveOccurred())
			Expect(fc.SetMany(ctx, map[string]string{"y": "2"})).To(HaveOccurred())
			Expect(fc.Delete(ctx, "x")).To(HaveOccurred())

			// Corrupt L2 payload envelope handling
			l2.SetGetError(nil)
			l2.SetSetError(nil)
			l2.SetDeleteError(nil)
			Expect(l2.Set(ctx, "rays:cache:fc:g0:empty", []byte{}, 0)).NotTo(HaveOccurred())
			Expect(l2.Set(ctx, "rays:cache:fc:g0:badmarker", []byte{0x99, 0x01}, 0)).NotTo(HaveOccurred())
			Expect(l2.Set(ctx, "rays:cache:fc:g0:badjson", []byte{0x01, '{'}, 0)).NotTo(HaveOccurred())
			_, err = fc.Get(ctx, "empty")
			Expect(err).To(HaveOccurred())
			_, err = fc.Get(ctx, "badmarker")
			Expect(err).To(HaveOccurred())
			_, err = fc.Get(ctx, "badjson")
			Expect(err).To(HaveOccurred())
			_, err = fc.GetMany(ctx, []string{"badjson"})
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("DefaultCacheManager, GetCache, and CacheRef", func() {
		It("manages named caches, L2 engines, stats, invalidation, CacheRefs, and shutdown", func() {
			ctx := context.Background()
			clk := cachetesting.NewFakeClock(time.Time{})
			l2 := cachetesting.NewFakeL2Store("fake:primary", clk)
			bus := cachetesting.NewRecordingInvalidationBus(false)

			named := DefaultCacheConfig()
			named.TTL = 2 * time.Minute
			named.L2.Provider = "fake:primary"
			named.JanitorInterval = 0

			mgr := cache.NewCacheManager(
				&cache.ManagerConfig{
					NamedConfigs: map[string]CacheConfig{
						"users":           named,
						"custom":          named,
						"bareL1":          named,
						"Implicit":        named,
						"cfg-placeholder": named,
						"cfg-object":      named,
					},
				},
				map[string]L2StoreEngine{
					"fake": fakeL2Engine{store: l2},
					"bad":  fakeL2Engine{err: NewCacheError(CacheL2ErrorName, "init err")},
				},
				[]CacheEventListener{&cachetesting.RecordingEventListener{}},
				OptionalOf[InvalidationBus](bus),
				clk,
				nil,
			)
			Expect(mgr.InstanceID()).NotTo(BeEmpty())
			Expect(mgr.KeyPrefix()).To(Equal("rays:cache"))
			Expect(mgr.SubscribeInvalidation()).NotTo(HaveOccurred())

			// GetCache creates and caches typed instance
			c1, err := cache.GetCache[string, string](mgr, "users")
			Expect(err).NotTo(HaveOccurred())
			c1Again, err := cache.GetCache[string, string](mgr, "users")
			Expect(err).NotTo(HaveOccurred())
			Expect(c1Again).To(BeIdenticalTo(c1))

			// Type mismatch rejected
			_, err = cache.GetCache[int, string](mgr, "users")
			Expect(err).To(HaveOccurred())

			// Nil manager / empty name rejected
			_, err = cache.GetCache[string, string](nil, "x")
			Expect(err).To(HaveOccurred())
			_, err = cache.GetCache[string, string](mgr, "")
			Expect(err).To(HaveOccurred())

			// L2 resolution edge cases
			emptyL2, err := mgr.ResolveL2("")
			Expect(err).NotTo(HaveOccurred())
			Expect(emptyL2.IsEmpty()).To(BeTrue())
			_, err = mgr.ResolveL2("unknown:primary")
			Expect(err).To(HaveOccurred())
			_, err = mgr.ResolveL2("bad")
			Expect(err).To(HaveOccurred())
			cCodec, err := mgr.ResolveCodec(CodecTypes.JSON, CompressionTypes.NONE)
			Expect(err).NotTo(HaveOccurred())
			Expect(cCodec.Name()).To(Equal(codec.JSONCodec{}.Name()))

			// Register validation
			Expect(mgr.Register(nil)).To(HaveOccurred())
			Expect(mgr.Register(c1)).To(HaveOccurred())

			// BindCacheRefs on a Service struct
			svc := &sampleService{}
			Expect(cache.BindCacheRefs(svc, mgr)).NotTo(HaveOccurred())
			Expect(svc.Users.Cache()).To(BeIdenticalTo(c1))
			Expect(svc.Users.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeTrue())
			Expect(svc.Implicit.Cache()).NotTo(BeNil())
			Expect(svc.Implicit.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeTrue())
			Expect(svc.Custom.Cache()).NotTo(BeNil())
			Expect(svc.Custom.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeFalse())
			Expect(svc.BareL1.Cache()).NotTo(BeNil())
			Expect(svc.BareL1.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeFalse())

			// BindCacheRefs validation errors
			Expect(cache.BindCacheRefs(nil, mgr)).To(HaveOccurred())
			Expect(cache.BindCacheRefs("not-a-ptr", mgr)).To(HaveOccurred())

			type badTTLService struct {
				C cache.CacheRef[string, string] `@:"Cache{TTL=nope}"`
			}
			Expect(cache.BindCacheRefs(&badTTLService{}, mgr)).To(HaveOccurred())

			type badTTIService struct {
				C cache.CacheRef[string, string] `@:"Cache{TTI=nope}"`
			}
			Expect(cache.BindCacheRefs(&badTTIService{}, mgr)).To(HaveOccurred())

			type badL1Service struct {
				C cache.CacheRef[string, string] `@:"Cache{L1Only=maybe}"`
			}
			Expect(cache.BindCacheRefs(&badL1Service{}, mgr)).To(HaveOccurred())

			type badOptService struct {
				C cache.CacheRef[string, string] `@:"Cache{bogus=1}"`
			}
			Expect(cache.BindCacheRefs(&badOptService{}, mgr)).To(HaveOccurred())

			type badLegacyCaseService struct {
				C cache.CacheRef[string, string] `@:"Cache{ttl=1m}"`
			}
			Expect(cache.BindCacheRefs(&badLegacyCaseService{}, mgr)).To(HaveOccurred())

			type badBareNameService struct {
				C cache.CacheRef[string, string] `@:"Cache{users}"`
			}
			Expect(cache.BindCacheRefs(&badBareNameService{}, mgr)).To(HaveOccurred())

			type badLegacyBareFlagService struct {
				C cache.CacheRef[string, string] `@:"Cache{l1Only}"`
			}
			Expect(cache.BindCacheRefs(&badLegacyBareFlagService{}, mgr)).To(HaveOccurred())

			type unclosedBraceService struct {
				C cache.CacheRef[string, string] `@:"Cache{TTL=5m"`
			}
			Expect(cache.BindCacheRefs(&unclosedBraceService{}, mgr)).To(HaveOccurred())

			type negativeTTLService struct {
				C cache.CacheRef[string, string] `@:"Cache{TTL=-1s}"`
			}
			Expect(cache.BindCacheRefs(&negativeTTLService{}, mgr)).To(HaveOccurred())

			type negativeTTIService struct {
				C cache.CacheRef[string, string] `@:"Cache{TTI=-1s}"`
			}
			Expect(cache.BindCacheRefs(&negativeTTIService{}, mgr)).To(HaveOccurred())

			type emptyEntryService struct {
				C cache.CacheRef[string, string] `@:"Cache{,Name=users}"`
			}
			Expect(cache.BindCacheRefs(&emptyEntryService{}, mgr)).To(HaveOccurred())

			type upperCaseDirectiveService struct {
				C cache.CacheRef[string, string] `@:"CACHE{Name=users}"`
			}
			caseErr := cache.BindCacheRefs(&upperCaseDirectiveService{}, mgr)
			Expect(caseErr).To(HaveOccurred())
			Expect(caseErr.Name()).To(Equal(CacheTagErrorName))

			type lowerCaseDirectiveService struct {
				C cache.CacheRef[string, string] `@:"cache{Name=users}"`
			}
			caseErr = cache.BindCacheRefs(&lowerCaseDirectiveService{}, mgr)
			Expect(caseErr).To(HaveOccurred())
			Expect(caseErr.Name()).To(Equal(CacheTagErrorName))

			// Non-CacheRef fields with repository @:"Cache{...}" directives are ignored by BindCacheRefs
			type mixedRepoAndRefService struct {
				FindByEmail func(string) string            `@:"Cache{Skip}"`
				Ref         cache.CacheRef[string, string] `@:"Cache{Name=mixedRef}"`
			}
			mixedSvc := &mixedRepoAndRefService{}
			Expect(cache.BindCacheRefs(mixedSvc, mgr)).NotTo(HaveOccurred())
			Expect(mixedSvc.Ref.Cache()).NotTo(BeNil())
			Expect(mixedSvc.Ref.Cache().Name()).To(Equal("mixedRef"))

			// Atomic 2-pass validation: a malformed tag on a later field leaves earlier fields and manager untouched
			type atomicRefService struct {
				First  cache.CacheRef[string, string] `@:"Cache{Name=atomicOK}"`
				Second cache.CacheRef[string, string] `@:"Cache{TTL=nope}"`
			}
			atomicSvc := &atomicRefService{}
			atomicErr := cache.BindCacheRefs(atomicSvc, mgr)
			Expect(atomicErr).To(HaveOccurred())
			Expect(atomicErr.Name()).To(Equal(CacheTagErrorName))
			Expect(atomicSvc.First.Cache()).To(BeNil())
			Expect(mgr.Lookup("atomicOK").IsEmpty()).To(BeTrue())

			// Declarative ${...} placeholder interpolation and direct YAML config object binding via Rays DefaultTypeCache
			raystesting.GetContainer().Reset()
			Expect(raystesting.GetContainer().LoadConfigAt(map[string]any{
				"ref": map[string]any{
					"name": "cfg-placeholder",
					"ttl":  "45s",
					"obj": map[string]any{
						"name": "cfg-object",
						"ttl":  "90s",
						"tti":  "15s",
					},
				},
			}, "app")).NotTo(HaveOccurred())
			Expect(raystesting.GetContainer().Initialize()).NotTo(HaveOccurred())
			defer raystesting.GetContainer().Reset()

			type configDrivenRefService struct {
				Placeholder cache.CacheRef[string, string] `@:"Cache{Name=${app.ref.name:fallback},TTL=${app.ref.ttl:2m}}"`
				ConfigObj   cache.CacheRef[string, string] `@:"Cache${app.ref.obj}{L1Only}"`
			}
			cfgSvc := &configDrivenRefService{}
			Expect(cache.BindCacheRefs(cfgSvc, mgr)).NotTo(HaveOccurred())
			Expect(cfgSvc.Placeholder.Cache()).NotTo(BeNil())
			Expect(cfgSvc.Placeholder.Cache().Name()).To(Equal("cfg-placeholder"))
			Expect(cfgSvc.Placeholder.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeTrue())
			Expect(cfgSvc.ConfigObj.Cache()).NotTo(BeNil())
			Expect(cfgSvc.ConfigObj.Cache().Name()).To(Equal("cfg-object"))
			Expect(cfgSvc.ConfigObj.Cache().(*cache.TieredCache[string, string]).HasL2()).To(BeFalse())

			// Incompatible L1-only request against existing L2-backed cache is rejected
			_, err = cache.GetCache[string, string](mgr, "users", WithDisableL2[string, string]())
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			// Names, Stats, ClearAll, ApplyRemoteInvalidation
			Expect(mgr.Names()).To(ContainElements("users", "custom", "Implicit"))
			Expect(mgr.Stats()).To(HaveKey("users"))
			Expect(mgr.ClearAll(ctx)).NotTo(HaveOccurred())

			// Remote invalidation routing (specific, broadcast, and self-echo)
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: mgr.InstanceID(),
				CacheName:  "users",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
			// Cache registered with custom KeyPrefix receives events matching its own prefix
			customPfxCache, err := cache.GetCache[string, string](mgr, "custom-pfx", WithKeyPrefix[string, string]("other:prefix"))
			Expect(err).NotTo(HaveOccurred())
			Expect(customPfxCache.Set(ctx, "k", "v")).NotTo(HaveOccurred())
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "peer",
				KeyPrefix:  "other:prefix",
				CacheName:  "custom-pfx",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
			optCustom, err := customPfxCache.Get(ctx, "k")
			Expect(err).NotTo(HaveOccurred())
			Expect(optCustom.IsEmpty()).To(BeTrue())

			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "peer",
				KeyPrefix:  "other:prefix",
				CacheName:  "users",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "peer",
				CacheName:  "users",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "peer",
				CacheName:  "unknown",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
				InstanceID: "peer",
				Action:     InvalidationActions.CLEAR,
			})).NotTo(HaveOccurred())

			// Error propagation from stub caches on ClearAll / ApplyRemoteInvalidation / Close
			stubErr := NewCacheError(CacheErrorName, "stub fail")
			Expect(mgr.Register(&stubUntypedCache{name: "stub", clearErr: stubErr, closeErr: stubErr, remErr: stubErr})).NotTo(HaveOccurred())
			Expect(mgr.ClearAll(ctx)).To(HaveOccurred())
			Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{InstanceID: "peer"})).To(HaveOccurred())

			Expect(mgr.Close()).To(HaveOccurred())
			Expect(mgr.Close()).NotTo(HaveOccurred()) // idempotent
			Expect(l2.Closed()).To(BeTrue())
			Expect(mgr.Register(&stubUntypedCache{name: "after-close"})).To(HaveOccurred())
			_, err = mgr.ResolveL2("fake:secondary")
			Expect(err).To(HaveOccurred())
		})
	})
})
