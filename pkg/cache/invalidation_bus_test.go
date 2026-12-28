package cache_test

import (
	"context"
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
	onSubscribe func()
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
		h.onSubscribe()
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
			onSubscribe: func() {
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
