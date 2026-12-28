package cache_test

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	raystesting "github.com/BeamFoundry/rays/pkg/testing"
)

type fakeNativeL2Store struct {
	*cachetesting.FakeL2Store
	ps messaging.PubSub
}

func (s *fakeNativeL2Store) PubSub() messaging.PubSub {
	return s.ps
}

var _ NativePubSubProvider = (*fakeNativeL2Store)(nil)

type fakeMessagingProvider struct {
	Manager
	brokers map[string]messaging.PubSub
	err     Error
}

func (p *fakeMessagingProvider) Provide(name string) (messaging.PubSub, Error) {
	if p.err != nil {
		return nil, p.err
	}
	if ps, ok := p.brokers[name]; ok {
		return ps, nil
	}
	return nil, NewCacheError(CacheConfigErrorName, "unknown broker", "broker", name)
}

func (p *fakeMessagingProvider) Publisher(name string) (messaging.Publisher, Error) {
	return p.Provide(name)
}

func (p *fakeMessagingProvider) Subscriber(name string) (messaging.Subscriber, Error) {
	return p.Provide(name)
}

func (p *fakeMessagingProvider) Close() Error { return nil }

type closeErrSub struct {
	messaging.Subscription
	closeErr Error
}

func (s *closeErrSub) Close() Error {
	Expect(s.Subscription.Close()).NotTo(HaveOccurred())
	return s.closeErr
}

type hookablePubSub struct {
	messaging.PubSub
	onSubscribe func(ctx context.Context)
	subErr      Error
	subCloseErr Error
}

func (h *hookablePubSub) Subscribe(
	ctx context.Context,
	topic string,
	handler messaging.HandlerFunc,
	opts ...messaging.SubscribeOption,
) (messaging.Subscription, Error) {
	if h.onSubscribe != nil {
		h.onSubscribe(ctx)
	}
	if h.subErr != nil {
		return nil, h.subErr
	}
	sub, err := h.PubSub.Subscribe(ctx, topic, handler, opts...)
	if err != nil {
		return nil, err
	}
	if h.subCloseErr != nil {
		sub = &closeErrSub{Subscription: sub, closeErr: h.subCloseErr}
	}
	return sub, nil
}

type nonComparablePubSub struct {
	messaging.PubSub
	uncomparable []int //nolint:unused // Intentionally makes struct non-comparable for map-key guard test
}

// wrapperOverInterface has a statically comparable struct type, but its embedded interface
// can hold a non-comparable dynamic value (so reflect.Type.Comparable() is true while
// reflect.Value.Comparable() is false).
type wrapperOverInterface struct {
	messaging.PubSub
}

type nonComparableCustomBus struct {
	inner *cachetesting.RecordingInvalidationBus
	extra []int //nolint:unused // Intentionally non-comparable value-receiver InvalidationBus
}

func (b nonComparableCustomBus) Publish(ctx context.Context, ev *InvalidationEvent) Error {
	return b.inner.Publish(ctx, ev)
}

func (b nonComparableCustomBus) Subscribe(h func(context.Context, *InvalidationEvent) Error) Error {
	return b.inner.Subscribe(h)
}

func (b nonComparableCustomBus) Close() Error {
	return b.inner.Close()
}

type externalAwareCache struct {
	bus InvalidationBus
	stubUntypedCache
	cleared atomic.Int32
}

func (c *externalAwareCache) InvalidationBus() InvalidationBus { return c.bus }

func (c *externalAwareCache) ApplyRemoteInvalidation(_ context.Context, _ *InvalidationEvent) Error {
	c.cleared.Add(1)
	return nil
}

var _ = Describe("MessagingInvalidationBus & Per-Cache Bus Resolution", func() {
	It("covers MessagingInvalidationBus construction, publish/subscribe, malformed payloads, concurrent close, and error paths", func() {
		ctx := context.Background()
		logger := raystesting.GetContainer().Logger()

		// Validation errors
		_, err := cache.NewMessagingInvalidationBus(nil, "topic")
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		ps := messaging.NewFakePubSub()
		defer func() { Expect(ps.Close()).NotTo(HaveOccurred()) }()

		_, err = cache.NewMessagingInvalidationBus(ps, "   ")
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		bus, err := cache.NewMessagingInvalidationBus(
			ps,
			"rays:cache:invalidation",
			nil,
			cache.WithBusInstanceID("node-a"),
			cache.WithBusMarshaler(messaging.DefaultMarshaler()),
			cache.WithBusLogger(logger),
			cache.WithBusSubscribeTimeout(2*time.Second),
			cache.WithBusContext(ctx),
		)
		Expect(err).NotTo(HaveOccurred())
		Expect(bus.Topic()).To(Equal("rays:cache:invalidation"))

		// Nil handler rejected
		Expect(bus.Subscribe(nil)).To(HaveOccurred())

		// Subscribe and verify broadcast delivery + malformed payload drop + nil message guard
		var received atomic.Int32
		Expect(bus.Subscribe(func(_ context.Context, ev *InvalidationEvent) Error {
			if ev.CacheName == "users" {
				received.Add(1)
			}
			return nil
		})).NotTo(HaveOccurred())

		// Nil event is a no-op; nil ctx defaults to context.Background()
		Expect(bus.Publish(ctx, nil)).NotTo(HaveOccurred())
		//nolint:staticcheck // Intentionally testing nil-context normalization
		Expect(bus.Publish(nil, &InvalidationEvent{
			InstanceID: "node-b",
			CacheName:  "users",
			Action:     InvalidationActions.DELETE,
			Keys:       []string{"k1"},
		})).NotTo(HaveOccurred())
		Expect(received.Load()).To(Equal(int32(1)))

		// Malformed payload is logged and dropped cleanly (returning nil so brokers do not infinite-retry)
		Expect(ps.Publish(ctx, "rays:cache:invalidation", messaging.NewMessage("", []byte("{not-json")))).NotTo(HaveOccurred())
		Expect(received.Load()).To(Equal(int32(1)))

		// Direct nil message delivery to wrapped handler is safely ignored
		var capturedHandler messaging.HandlerFunc
		nilMsgPS := &nilDeliveringPubSub{PubSub: ps, capture: func(h messaging.HandlerFunc) { capturedHandler = h }}
		nilMsgBus, err := cache.NewMessagingInvalidationBus(nilMsgPS, "nil-topic")
		Expect(err).NotTo(HaveOccurred())
		Expect(nilMsgBus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error { return nil })).NotTo(HaveOccurred())
		Expect(capturedHandler(ctx, nil)).NotTo(HaveOccurred())
		Expect(nilMsgBus.Close()).NotTo(HaveOccurred())

		// Close propagates subscription close error, is idempotent, and does NOT close borrowed FakePubSub
		subCloseErr := NewCacheError(CacheErrorName, "sub close boom")
		errSubPS := &hookablePubSub{PubSub: ps, subCloseErr: subCloseErr}
		busWithCloseErr, err := cache.NewMessagingInvalidationBus(errSubPS, "err-close-topic")
		Expect(err).NotTo(HaveOccurred())
		Expect(busWithCloseErr.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error { return nil })).NotTo(HaveOccurred())
		Expect(busWithCloseErr.Close()).To(HaveOccurred())
		Expect(busWithCloseErr.Close()).NotTo(HaveOccurred())

		// Publish and Subscribe on closed bus fail with CacheClosedError
		Expect(bus.Close()).NotTo(HaveOccurred())
		Expect(bus.Close()).NotTo(HaveOccurred())
		pubErr := bus.Publish(ctx, &InvalidationEvent{CacheName: "users"})
		Expect(pubErr).To(HaveOccurred())
		Expect(pubErr.Name()).To(Equal(CacheClosedErrorName))
		subErr := bus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error { return nil })
		Expect(subErr).To(HaveOccurred())
		Expect(subErr.Name()).To(Equal(CacheClosedErrorName))

		// Subscribe error from underlying PubSub propagates
		failPS := &hookablePubSub{PubSub: ps, subErr: NewCacheError(CacheErrorName, "sub fail")}
		failBus, err := cache.NewMessagingInvalidationBus(failPS, "fail-topic")
		Expect(err).NotTo(HaveOccurred())
		Expect(failBus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error { return nil })).To(HaveOccurred())

		// Concurrent Close while Subscribe is in flight closes the new subscription and returns CacheClosedError
		var concBus *cache.MessagingInvalidationBus
		concPS := &hookablePubSub{
			PubSub: ps,
			onSubscribe: func(_ context.Context) {
				Expect(concBus.Close()).NotTo(HaveOccurred())
			},
		}
		concBus, err = cache.NewMessagingInvalidationBus(concPS, "conc-topic")
		Expect(err).NotTo(HaveOccurred())
		concErr := concBus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error { return nil })
		Expect(concErr).To(HaveOccurred())
		Expect(concErr.Name()).To(Equal(CacheClosedErrorName))
	})

	It("resolves AUTO, NATIVE, MESSAGING, and NONE modes across L2-native PubSub, MessagingProvider, L1Only, and FailMode", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})
		logger := raystesting.GetContainer().Logger()

		nativePS := messaging.NewFakePubSub()
		defer func() { Expect(nativePS.Close()).NotTo(HaveOccurred()) }()
		messagingPS := messaging.NewFakePubSub()
		defer func() { Expect(messagingPS.Close()).NotTo(HaveOccurred()) }()

		sharedL2 := &fakeNativeL2Store{
			FakeL2Store: cachetesting.NewFakeL2Store("redis:primary", clk),
			ps:          nativePS,
		}
		memcacheL2 := cachetesting.NewFakeL2Store("memcache:primary", clk)
		mp := &fakeMessagingProvider{
			brokers: map[string]messaging.PubSub{
				"default": messagingPS,
				"events":  messagingPS,
			},
		}

		// Two peer managers sharing native Redis PubSub and Rays MessagingProvider
		redisCfg := DefaultCacheConfig()
		redisCfg.JanitorInterval = 0
		redisCfg.L2.Provider = "redis:primary"

		memcacheCfg := DefaultCacheConfig()
		memcacheCfg.JanitorInterval = 0
		memcacheCfg.L2.Provider = "memcache:primary"

		noneCfg := DefaultCacheConfig()
		noneCfg.JanitorInterval = 0
		noneCfg.Invalidation.Mode = InvalidationModes.NONE

		explicitMsgCfg := DefaultCacheConfig()
		explicitMsgCfg.JanitorInterval = 0
		explicitMsgCfg.L2.Provider = "redis:primary"
		explicitMsgCfg.Invalidation.Mode = InvalidationModes.MESSAGING
		explicitMsgCfg.Invalidation.Broker = ""
		explicitMsgCfg.Invalidation.Topic = "custom:topic"

		nativeExplicitCfg := DefaultCacheConfig()
		nativeExplicitCfg.JanitorInterval = 0
		nativeExplicitCfg.L2.Provider = "redis:primary"
		nativeExplicitCfg.Invalidation.Mode = InvalidationModes.NATIVE

		newPeerMgr := func(id string) *cache.DefaultCacheManager {
			return cache.NewCacheManager(
				&cache.ManagerConfig{
					InstanceID: id,
					NamedConfigs: map[string]CacheConfig{
						"redis-users":   redisCfg,
						"redis-orders":  redisCfg,
						"mc-items":      memcacheCfg,
						"local-none":    noneCfg,
						"explicit-msg":  explicitMsgCfg,
						"native-strict": nativeExplicitCfg,
					},
				},
				map[string]L2StoreEngine{
					"redis":    fakeL2Engine{store: sharedL2},
					"memcache": fakeL2Engine{store: memcacheL2},
				},
				nil,
				OptionalEmpty[InvalidationBus](),
				clk,
				logger,
				nil,
				cache.WithMessagingProvider(mp),
			)
		}

		mgrA := newPeerMgr("node-a")
		mgrB := newPeerMgr("node-b")
		defer func() {
			Expect(mgrA.Close()).NotTo(HaveOccurred())
			Expect(mgrB.Close()).NotTo(HaveOccurred())
		}()

		// 1. AUTO + NativePubSubProvider (Redis): peer invalidation propagates over nativePS,
		//    and two caches on the same store+topic share one managed bus!
		cA1, err := cache.GetCache[string, string](mgrA, "redis-users")
		Expect(err).NotTo(HaveOccurred())
		cB1, err := cache.GetCache[string, string](mgrB, "redis-users")
		Expect(err).NotTo(HaveOccurred())
		_, err = cache.GetCache[string, string](mgrA, "redis-orders")
		Expect(err).NotTo(HaveOccurred())

		Expect(cA1.Set(ctx, "u1", "v1")).NotTo(HaveOccurred())
		vB, err := cB1.Get(ctx, "u1")
		Expect(err).NotTo(HaveOccurred())
		Expect(vB.OrElse("")).To(Equal("v1"))

		// Update on A invalidates B's L1 via native PubSub so B reads v2 from L2!
		Expect(cA1.Set(ctx, "u1", "v2")).NotTo(HaveOccurred())
		vB, err = cB1.Get(ctx, "u1")
		Expect(err).NotTo(HaveOccurred())
		Expect(vB.OrElse("")).To(Equal("v2"))

		// 2. AUTO + Memcached (no native PubSub): falls back to MessagingProvider ("default")!
		mcA, err := cache.GetCache[string, string](mgrA, "mc-items")
		Expect(err).NotTo(HaveOccurred())
		mcB, err := cache.GetCache[string, string](mgrB, "mc-items")
		Expect(err).NotTo(HaveOccurred())
		Expect(mcA.Set(ctx, "i1", "one")).NotTo(HaveOccurred())
		vMC, err := mcB.Get(ctx, "i1")
		Expect(err).NotTo(HaveOccurred())
		Expect(vMC.OrElse("")).To(Equal("one"))
		Expect(mcA.Set(ctx, "i1", "two")).NotTo(HaveOccurred())
		vMC, err = mcB.Get(ctx, "i1")
		Expect(err).NotTo(HaveOccurred())
		Expect(vMC.OrElse("")).To(Equal("two"))

		// 3. Explicit MESSAGING overrides native Redis PubSub and uses custom Topic + default broker fallback
		msgA, err := cache.GetCache[string, string](mgrA, "explicit-msg")
		Expect(err).NotTo(HaveOccurred())
		msgB, err := cache.GetCache[string, string](mgrB, "explicit-msg")
		Expect(err).NotTo(HaveOccurred())
		Expect(msgA.Set(ctx, "m1", "a")).NotTo(HaveOccurred())
		_, err = msgB.Get(ctx, "m1")
		Expect(err).NotTo(HaveOccurred())
		Expect(msgA.Set(ctx, "m1", "b")).NotTo(HaveOccurred())
		gotMsg, err := msgB.Get(ctx, "m1")
		Expect(err).NotTo(HaveOccurred())
		Expect(gotMsg.OrElse("")).To(Equal("b"))

		// 4. Explicit NATIVE on native L2 succeeds; NONE disables bus
		_, err = cache.GetCache[string, string](mgrA, "native-strict")
		Expect(err).NotTo(HaveOccurred())
		_, err = cache.GetCache[string, string](mgrA, "local-none")
		Expect(err).NotTo(HaveOccurred())

		// 5. L1Only (WithDisableL2) skips L2 native PubSub; WithL2Store passes explicit L2 store;
		//    ResolveInvalidationBus(nil, "", ...) uses defaults & keyPrefix
		_, err = cache.GetCache[string, string](mgrA, "l1only-cache", WithDisableL2[string, string](), WithKeyPrefix[string, string]("pfx2"))
		Expect(err).NotTo(HaveOccurred())
		_, err = cache.GetCache[string, string](mgrA, "direct-l2", WithL2Store[string, string](sharedL2))
		Expect(err).NotTo(HaveOccurred())
		defBusOpt, err := mgrA.ResolveInvalidationBus(nil, "", OptionalEmpty[L2Store]())
		Expect(err).NotTo(HaveOccurred())
		Expect(defBusOpt.IsPresent()).To(BeTrue())

		// 6. Error & failure-mode paths
		// NATIVE without L2 store -> CacheConfigError
		nativeNoL2 := DefaultCacheConfig()
		nativeNoL2.Invalidation.Mode = InvalidationModes.NATIVE
		_, err = mgrA.ResolveInvalidationBus(&nativeNoL2, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		// NATIVE on non-native L2 store (Memcached) -> CacheConfigError
		_, err = mgrA.ResolveInvalidationBus(&nativeNoL2, "", OptionalOf[L2Store](memcacheL2))
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		// NATIVE on broken NativePubSubProvider returning nil PubSub -> CacheConfigError
		nilNativeL2 := &fakeNativeL2Store{FakeL2Store: cachetesting.NewFakeL2Store("broken:primary", clk), ps: nil}
		_, err = mgrA.ResolveInvalidationBus(&nativeNoL2, "", OptionalOf[L2Store](nilNativeL2))
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		// MESSAGING without MessagingProvider -> CacheConfigError; AUTO without any bus/MP/native -> empty
		bareMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger)
		Expect(bareMgr.InvalidationBus().IsEmpty()).To(BeTrue())
		msgOnlyCfg := DefaultCacheConfig()
		msgOnlyCfg.Invalidation.Mode = InvalidationModes.MESSAGING
		_, err = bareMgr.ResolveInvalidationBus(&msgOnlyCfg, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheConfigErrorName))

		// GetCache propagates ResolveInvalidationBus config error
		_, err = cache.GetCache[string, string](bareMgr, "bad-msg", WithConfig[string, string](msgOnlyCfg))
		Expect(err).To(HaveOccurred())

		autoEmpty, err := bareMgr.ResolveInvalidationBus(nil, "", OptionalEmpty[L2Store]())
		Expect(err).NotTo(HaveOccurred())
		Expect(autoEmpty.IsEmpty()).To(BeTrue())
		Expect(bareMgr.Close()).NotTo(HaveOccurred())

		// MessagingProvider.Provide error fails fast in both MESSAGING and AUTO
		errMP := &fakeMessagingProvider{err: NewCacheError(CacheConfigErrorName, "broker missing")}
		errMPMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(errMP))
		_, err = errMPMgr.ResolveInvalidationBus(&msgOnlyCfg, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		autoBlankBroker := DefaultCacheConfig()
		autoBlankBroker.Invalidation.Broker = ""
		_, err = errMPMgr.ResolveInvalidationBus(&autoBlankBroker, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		Expect(errMPMgr.Close()).NotTo(HaveOccurred())

		// Transient Subscribe failure: FAIL_OPEN logs warning & returns empty; FAIL_CLOSED returns error
		failSubPS := &hookablePubSub{PubSub: messagingPS, subErr: NewCacheError(CacheErrorName, "broker down")}
		failSubMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": failSubPS}}
		failSubMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(failSubMP))
		openCfg := DefaultCacheConfig()
		openCfg.FailMode = FailModes.FAIL_OPEN
		openBus, err := failSubMgr.ResolveInvalidationBus(&openCfg, "", OptionalEmpty[L2Store]())
		Expect(err).NotTo(HaveOccurred())
		Expect(openBus.IsEmpty()).To(BeTrue())

		closedCfg := DefaultCacheConfig()
		closedCfg.FailMode = FailModes.FAIL_CLOSED
		_, err = failSubMgr.ResolveInvalidationBus(&closedCfg, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		Expect(failSubMgr.Close()).NotTo(HaveOccurred())

		// Closed manager rejects ResolveInvalidationBus with CacheClosedError
		closedMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(mp))
		Expect(closedMgr.Close()).NotTo(HaveOccurred())
		_, err = closedMgr.ResolveInvalidationBus(&msgOnlyCfg, "", OptionalEmpty[L2Store]())
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheClosedErrorName))

		// Manager.Close propagates managedBus close error and custom bus close error
		closeErrPS := &hookablePubSub{PubSub: messagingPS, subCloseErr: NewCacheError(CacheErrorName, "managed close err")}
		closeErrMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": closeErrPS}}
		mClose1 := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(closeErrMP))
		_, err = mClose1.ResolveInvalidationBus(&msgOnlyCfg, "", OptionalEmpty[L2Store]())
		Expect(err).NotTo(HaveOccurred())
		Expect(mClose1.Close()).To(HaveOccurred())

		customCloseBus := cachetesting.NewRecordingInvalidationBus(false)
		customCloseBus.SetCloseError(NewCacheError(CacheErrorName, "custom bus close err"))
		mClose2 := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalOf[InvalidationBus](customCloseBus), clk, logger)
		Expect(mClose2.Close()).To(HaveOccurred())
	})

	It("enforces route-scoped remote dispatch, NONE exclusion, transport-identity keying, WithKeyPrefix(\"\"), and non-blocking Subscribe", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})
		logger := raystesting.GetContainer().Logger()

		// 1. Route-scoped remote invalidation + NONE exclusion
		psA := messaging.NewFakePubSub()
		psB := messaging.NewFakePubSub()
		defer func() {
			Expect(psA.Close()).NotTo(HaveOccurred())
			Expect(psB.Close()).NotTo(HaveOccurred())
		}()
		mp := &fakeMessagingProvider{
			brokers: map[string]messaging.PubSub{
				"brokerA": psA,
				"brokerB": psB,
			},
		}

		cfgA := DefaultCacheConfig()
		cfgA.JanitorInterval = 0
		cfgA.Invalidation.Mode = InvalidationModes.MESSAGING
		cfgA.Invalidation.Broker = "brokerA"
		cfgA.Invalidation.Topic = "topic:a"

		cfgB := DefaultCacheConfig()
		cfgB.JanitorInterval = 0
		cfgB.Invalidation.Mode = InvalidationModes.MESSAGING
		cfgB.Invalidation.Broker = "brokerB"
		cfgB.Invalidation.Topic = "topic:b"

		cfgNone := DefaultCacheConfig()
		cfgNone.JanitorInterval = 0
		cfgNone.Invalidation.Mode = InvalidationModes.NONE

		mgr := cache.NewCacheManager(
			&cache.ManagerConfig{
				InstanceID: "node-1",
				NamedConfigs: map[string]CacheConfig{
					"cacheA":    cfgA,
					"cacheB":    cfgB,
					"cacheNone": cfgNone,
				},
			},
			nil,
			nil,
			OptionalEmpty[InvalidationBus](),
			clk,
			logger,
			cache.WithMessagingProvider(mp),
		)
		defer func() { Expect(mgr.Close()).NotTo(HaveOccurred()) }()

		cA, err := cache.GetCache[string, string](mgr, "cacheA")
		Expect(err).NotTo(HaveOccurred())
		cB, err := cache.GetCache[string, string](mgr, "cacheB")
		Expect(err).NotTo(HaveOccurred())
		cNone, err := cache.GetCache[string, string](mgr, "cacheNone")
		Expect(err).NotTo(HaveOccurred())
		// Register a non-invalidationBusAware stub cache to verify bus-scoped dispatch skips it
		Expect(mgr.Register(&stubUntypedCache{name: "stub-unaware", remErr: NewCacheError(CacheErrorName, "should not be called")})).NotTo(HaveOccurred())

		Expect(cA.Set(ctx, "k", "va")).NotTo(HaveOccurred())
		Expect(cB.Set(ctx, "k", "vb")).NotTo(HaveOccurred())
		Expect(cNone.Set(ctx, "k", "vn")).NotTo(HaveOccurred())

		// Broadcast CLEAR (empty CacheName) on topic:a must clear ONLY cacheA — NOT cacheB, cacheNone, or stub-unaware!
		Expect(messaging.PublishTyped(ctx, psA, messaging.DefaultMarshaler(), "topic:a", &InvalidationEvent{
			InstanceID: "peer",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())

		Expect(cA.Get(ctx, "k")).To(Equal(OptionalEmpty[string]()))
		Expect(cB.Get(ctx, "k")).To(Equal(OptionalOf("vb")))
		Expect(cNone.Get(ctx, "k")).To(Equal(OptionalOf("vn")))

		// Targeted event on topic:a naming cacheB or cacheNone is ignored by route scoping
		Expect(messaging.PublishTyped(ctx, psA, messaging.DefaultMarshaler(), "topic:a", &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "cacheB",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		Expect(cB.Get(ctx, "k")).To(Equal(OptionalOf("vb")))

		// Direct ApplyRemoteInvalidation on a NONE-mode cache is also ignored by TieredCache defense-in-depth
		Expect(mgr.ApplyRemoteInvalidation(ctx, &InvalidationEvent{
			InstanceID: "peer",
			CacheName:  "cacheNone",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		Expect(cNone.Get(ctx, "k")).To(Equal(OptionalOf("vn")))

		// Custom InvalidationBus Beam subscribed via SubscribeInvalidation delivers only to caches bound to it (not NONE caches)
		customFanOut := cachetesting.NewRecordingInvalidationBus(true)
		customMgr := cache.NewCacheManager(
			&cache.ManagerConfig{
				InstanceID:   "custom-node",
				NamedConfigs: map[string]CacheConfig{"localOnly": cfgNone},
			},
			nil,
			nil,
			OptionalOf[InvalidationBus](customFanOut),
			clk,
			logger,
		)
		defer func() { Expect(customMgr.Close()).NotTo(HaveOccurred()) }()
		Expect(customMgr.SubscribeInvalidation()).NotTo(HaveOccurred())
		cCustom, err := cache.GetCache[string, string](customMgr, "customCache")
		Expect(err).NotTo(HaveOccurred())
		cLocalOnly, err := cache.GetCache[string, string](customMgr, "localOnly")
		Expect(err).NotTo(HaveOccurred())
		Expect(cCustom.Set(ctx, "k", "vc")).NotTo(HaveOccurred())
		Expect(cLocalOnly.Set(ctx, "k", "vl")).NotTo(HaveOccurred())
		Expect(customFanOut.Publish(ctx, &InvalidationEvent{
			InstanceID: "other-peer",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		Expect(cCustom.Get(ctx, "k")).To(Equal(OptionalEmpty[string]()))
		Expect(cLocalOnly.Get(ctx, "k")).To(Equal(OptionalOf("vl")))

		// External UntypedCache implementing exported InvalidationBusAware receives bus-scoped invalidations
		// whether enrolled via mgr.InvalidationBus() or via the original comparable bus value directly!
		extViaMgr := &externalAwareCache{name: "ext-mgr", bus: customMgr.InvalidationBus().OrElse(nil)}
		extViaRaw := &externalAwareCache{name: "ext-raw", bus: customFanOut}
		extOtherBus := &externalAwareCache{name: "ext-other", bus: cachetesting.NewRecordingInvalidationBus(false)}
		Expect(customMgr.Register(extViaMgr)).NotTo(HaveOccurred())
		Expect(customMgr.Register(extViaRaw)).NotTo(HaveOccurred())
		Expect(customMgr.Register(extOtherBus)).NotTo(HaveOccurred())
		Expect(customFanOut.Publish(ctx, &InvalidationEvent{
			InstanceID: "other-peer",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		Expect(extViaMgr.cleared.Load()).To(Equal(int32(1)))
		Expect(extViaRaw.cleared.Load()).To(Equal(int32(1)))
		Expect(extOtherBus.cleared.Load()).To(Equal(int32(0)))

		// Non-comparable custom InvalidationBus value still delivers events to its enrolled caches via manager-owned handle!
		ncInner := cachetesting.NewRecordingInvalidationBus(true)
		ncMgr := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "nc-node"}, nil, nil, OptionalOf[InvalidationBus](nonComparableCustomBus{inner: ncInner}), clk, logger)
		defer func() { Expect(ncMgr.Close()).NotTo(HaveOccurred()) }()
		Expect(ncMgr.SubscribeInvalidation()).NotTo(HaveOccurred())
		cNC, err := cache.GetCache[string, string](ncMgr, "ncCache")
		Expect(err).NotTo(HaveOccurred())
		Expect(cNC.Set(ctx, "k", "v")).NotTo(HaveOccurred())
		Expect(ncInner.Publish(ctx, &InvalidationEvent{
			InstanceID: "nc-peer",
			CacheName:  "ncCache",
			Action:     InvalidationActions.CLEAR,
			Reason:     InvalidationReasons.CLEAR,
		})).NotTo(HaveOccurred())
		Expect(cNC.Get(ctx, "k")).To(Equal(OptionalEmpty[string]()))

		// 2. Transport-identity bus keying: two distinct native stores with the SAME Name() get distinct buses!
		psStore1 := messaging.NewFakePubSub()
		psStore2 := messaging.NewFakePubSub()
		defer func() {
			Expect(psStore1.Close()).NotTo(HaveOccurred())
			Expect(psStore2.Close()).NotTo(HaveOccurred())
		}()
		l2Store1 := &fakeNativeL2Store{FakeL2Store: cachetesting.NewFakeL2Store("redis:primary", clk), ps: psStore1}
		l2Store2 := &fakeNativeL2Store{FakeL2Store: cachetesting.NewFakeL2Store("redis:primary", clk), ps: psStore2}

		mgrID1 := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "id-1"}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger)
		mgrID2 := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "id-2"}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger)
		defer func() {
			Expect(mgrID1.Close()).NotTo(HaveOccurred())
			Expect(mgrID2.Close()).NotTo(HaveOccurred())
		}()

		c1A, err := cache.GetCache[string, string](mgrID1, "s1", WithL2Store[string, string](l2Store1))
		Expect(err).NotTo(HaveOccurred())
		c2A, err := cache.GetCache[string, string](mgrID1, "s2", WithL2Store[string, string](l2Store2))
		Expect(err).NotTo(HaveOccurred())
		c2B, err := cache.GetCache[string, string](mgrID2, "s2", WithL2Store[string, string](l2Store2))
		Expect(err).NotTo(HaveOccurred())

		Expect(c1A.Set(ctx, "x", "1")).NotTo(HaveOccurred())
		Expect(c2A.Set(ctx, "x", "old")).NotTo(HaveOccurred())
		Expect(c2B.Get(ctx, "x")).To(Equal(OptionalOf("old")))
		// Updating c2A publishes via psStore2 (NOT psStore1), invalidating c2B!
		Expect(c2A.Set(ctx, "x", "new")).NotTo(HaveOccurred())
		Expect(c2B.Get(ctx, "x")).To(Equal(OptionalOf("new")))

		// Non-comparable messaging.PubSub struct value AND statically comparable wrapper holding a non-comparable value
		// both route safely through unkeyedBuses without panicking on map lookup!
		nonCompStore := &fakeNativeL2Store{
			FakeL2Store: cachetesting.NewFakeL2Store("noncomp:primary", clk),
			ps:          nonComparablePubSub{PubSub: psStore1},
		}
		_, err = cache.GetCache[string, string](mgrID1, "noncomp-cache", WithL2Store[string, string](nonCompStore))
		Expect(err).NotTo(HaveOccurred())

		wrappedNonCompStore := &fakeNativeL2Store{
			FakeL2Store: cachetesting.NewFakeL2Store("wrapped-noncomp:primary", clk),
			ps:          wrapperOverInterface{PubSub: nonComparablePubSub{PubSub: psStore1}},
		}
		_, err = cache.GetCache[string, string](mgrID1, "wrapped-noncomp-cache", WithL2Store[string, string](wrappedNonCompStore))
		Expect(err).NotTo(HaveOccurred())

		// 3. Explicit WithKeyPrefix("") normalizes to defaultKeyPrefix ("rays:cache") for both cache and invalidation topic
		psPfx := messaging.NewFakePubSub()
		defer func() { Expect(psPfx.Close()).NotTo(HaveOccurred()) }()
		mpPfx := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": psPfx}}
		sharedL2Pfx := cachetesting.NewFakeL2Store("shared:pfx", clk)
		mgrPfxA := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "p-a", KeyPrefix: "pfxA"}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(mpPfx))
		mgrPfxB := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "p-b", KeyPrefix: "pfxB"}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(mpPfx))
		defer func() {
			Expect(mgrPfxA.Close()).NotTo(HaveOccurred())
			Expect(mgrPfxB.Close()).NotTo(HaveOccurred())
		}()
		cPfxA, err := cache.GetCache[string, string](mgrPfxA, "shared", WithL2Store[string, string](sharedL2Pfx), WithKeyPrefix[string, string](""))
		Expect(err).NotTo(HaveOccurred())
		cPfxB, err := cache.GetCache[string, string](mgrPfxB, "shared", WithL2Store[string, string](sharedL2Pfx), WithKeyPrefix[string, string](""))
		Expect(err).NotTo(HaveOccurred())
		Expect(cPfxA.Set(ctx, "k", "old")).NotTo(HaveOccurred())
		Expect(cPfxB.Get(ctx, "k")).To(Equal(OptionalOf("old")))
		Expect(cPfxA.Set(ctx, "k", "new")).NotTo(HaveOccurred())
		Expect(cPfxB.Get(ctx, "k")).To(Equal(OptionalOf("new")))

		// 4. Concurrent ResolveInvalidationBus coalescing (success, FAIL_OPEN/FAIL_CLOSED error, and concurrent Close)
		subEntered := make(chan struct{})
		subRelease := make(chan struct{})
		var subCalls atomic.Int32
		gatePS := &hookablePubSub{
			PubSub: psPfx,
			onSubscribe: func(_ context.Context) {
				if subCalls.Add(1) == 1 {
					close(subEntered)
					<-subRelease
				}
			},
		}
		gateMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": gatePS}}
		gateMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(gateMP))
		defer func() { Expect(gateMgr.Close()).NotTo(HaveOccurred()) }()

		var wg sync.WaitGroup
		var b1, b2 Optional[InvalidationBus]
		var e1, e2 Error
		wg.Add(2)
		go func() {
			defer wg.Done()
			b1, e1 = gateMgr.ResolveInvalidationBus(nil, "coal", OptionalEmpty[L2Store]())
		}()
		Eventually(subEntered, time.Second).Should(BeClosed())
		go func() {
			defer wg.Done()
			b2, e2 = gateMgr.ResolveInvalidationBus(nil, "coal", OptionalEmpty[L2Store]())
		}()
		time.Sleep(15 * time.Millisecond)
		close(subRelease)
		wg.Wait()
		Expect(e1).NotTo(HaveOccurred())
		Expect(e2).NotTo(HaveOccurred())
		Expect(b1.OrElse(nil)).To(BeIdenticalTo(b2.OrElse(nil)))
		Expect(subCalls.Load()).To(Equal(int32(1)))

		// Coalesced Subscribe failure respects waiter's FailMode (FAIL_OPEN -> empty, FAIL_CLOSED -> error)
		var failEnterOnce sync.Once
		failEntered := make(chan struct{})
		failRelease := make(chan struct{})
		failGatePS := &hookablePubSub{
			PubSub: psPfx,
			subErr: NewCacheError(CacheErrorName, "sub err"),
			onSubscribe: func(_ context.Context) {
				failEnterOnce.Do(func() { close(failEntered) })
				<-failRelease
			},
		}
		failGateMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": failGatePS}}
		failGateMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(failGateMP))
		defer func() { Expect(failGateMgr.Close()).NotTo(HaveOccurred()) }()

		openCfg := DefaultCacheConfig()
		openCfg.FailMode = FailModes.FAIL_OPEN
		closedCfg := DefaultCacheConfig()
		closedCfg.FailMode = FailModes.FAIL_CLOSED

		var wOpenOpt Optional[InvalidationBus]
		var wOpenErr, wClosedErr Error
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, leaderOpenErr := failGateMgr.ResolveInvalidationBus(&openCfg, "failcoal", OptionalEmpty[L2Store]())
			Expect(leaderOpenErr).NotTo(HaveOccurred())
		}()
		Eventually(failEntered, time.Second).Should(BeClosed())
		go func() {
			defer wg.Done()
			wOpenOpt, wOpenErr = failGateMgr.ResolveInvalidationBus(&openCfg, "failcoal", OptionalEmpty[L2Store]())
		}()
		go func() {
			defer wg.Done()
			_, wClosedErr = failGateMgr.ResolveInvalidationBus(&closedCfg, "failcoal", OptionalEmpty[L2Store]())
		}()
		time.Sleep(15 * time.Millisecond)
		close(failRelease)
		wg.Wait()
		Expect(wOpenErr).NotTo(HaveOccurred())
		Expect(wOpenOpt.IsEmpty()).To(BeTrue())
		Expect(wClosedErr).To(HaveOccurred())

		// Concurrent manager Close does NOT deadlock while Subscribe is blocked, and aborts waiters + late finisher!
		var closeEnterOnce sync.Once
		closeEntered := make(chan struct{})
		closeRelease := make(chan struct{})
		closeGatePS := &hookablePubSub{
			PubSub: psPfx,
			onSubscribe: func(_ context.Context) {
				closeEnterOnce.Do(func() { close(closeEntered) })
				<-closeRelease
			},
		}
		closeGateMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": closeGatePS}}
		closeGateMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(closeGateMP))

		var leaderErr, waiterErr Error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, leaderErr = closeGateMgr.ResolveInvalidationBus(&closedCfg, "closecoal", OptionalEmpty[L2Store]())
		}()
		Eventually(closeEntered, time.Second).Should(BeClosed())
		go func() {
			defer wg.Done()
			_, waiterErr = closeGateMgr.ResolveInvalidationBus(&closedCfg, "closecoal", OptionalEmpty[L2Store]())
		}()
		time.Sleep(15 * time.Millisecond)
		// Close must return promptly without waiting on closeRelease!
		Expect(closeGateMgr.Close()).NotTo(HaveOccurred())
		close(closeRelease)
		wg.Wait()
		Expect(leaderErr).To(HaveOccurred())
		Expect(leaderErr.Name()).To(Equal(CacheClosedErrorName))
		Expect(waiterErr).To(HaveOccurred())
		Expect(waiterErr.Name()).To(Equal(CacheClosedErrorName))

		// Shutdown canceling a context-aware Subscribe preserves CacheClosedError even under FAIL_OPEN!
		var cancelEnterOnce sync.Once
		cancelEntered := make(chan struct{})
		cancelGatePS := &hookablePubSub{
			PubSub: psPfx,
			subErr: NewCacheError(CacheErrorName, "ctx canceled"),
			onSubscribe: func(sctx context.Context) {
				cancelEnterOnce.Do(func() { close(cancelEntered) })
				<-sctx.Done()
			},
		}
		cancelGateMP := &fakeMessagingProvider{brokers: map[string]messaging.PubSub{"default": cancelGatePS}}
		cancelGateMgr := cache.NewCacheManager(&cache.ManagerConfig{}, nil, nil, OptionalEmpty[InvalidationBus](), clk, logger, cache.WithMessagingProvider(cancelGateMP))
		var openShutdownLeaderErr, openShutdownWaiterErr Error
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, openShutdownLeaderErr = cancelGateMgr.ResolveInvalidationBus(&openCfg, "shutdown-open", OptionalEmpty[L2Store]())
		}()
		Eventually(cancelEntered, time.Second).Should(BeClosed())
		go func() {
			defer wg.Done()
			_, openShutdownWaiterErr = cancelGateMgr.ResolveInvalidationBus(&openCfg, "shutdown-open", OptionalEmpty[L2Store]())
		}()
		time.Sleep(15 * time.Millisecond)
		Expect(cancelGateMgr.Close()).NotTo(HaveOccurred())
		wg.Wait()
		Expect(openShutdownLeaderErr).To(HaveOccurred())
		Expect(openShutdownLeaderErr.Name()).To(Equal(CacheClosedErrorName))
		Expect(openShutdownWaiterErr).To(HaveOccurred())
		Expect(openShutdownWaiterErr.Name()).To(Equal(CacheClosedErrorName))
	})
})

type nilDeliveringPubSub struct {
	messaging.PubSub
	capture func(messaging.HandlerFunc)
}

func (n *nilDeliveringPubSub) Subscribe(
	ctx context.Context,
	topic string,
	handler messaging.HandlerFunc,
	opts ...messaging.SubscribeOption,
) (messaging.Subscription, Error) {
	n.capture(handler)
	return n.PubSub.Subscribe(ctx, topic, handler, opts...)
}
