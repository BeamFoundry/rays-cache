package autoconfig_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/internal/autoconfig"
	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestAutoconfig(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Autoconfig Suite")
}

type testClockBean struct {
	Component
	clk *cachetesting.FakeClock
}

func (b *testClockBean) Now() time.Time { return b.clk.Now() }

var _ Clock = &testClockBean{}

type failingBusBean struct {
	Component
	bus *cachetesting.RecordingInvalidationBus
}

func (b *failingBusBean) Publish(ctx context.Context, ev *InvalidationEvent) Error {
	return b.bus.Publish(ctx, ev)
}

func (b *failingBusBean) Subscribe(h func(context.Context, *InvalidationEvent) Error) Error {
	return b.bus.Subscribe(h)
}

func (b *failingBusBean) Close() Error {
	return b.bus.Close()
}

var _ InvalidationBus = &failingBusBean{}

type fakeMessagingProviderBean struct {
	Component
	Manager
	ps messaging.PubSub
}

func (p *fakeMessagingProviderBean) Provide(_ string) (messaging.PubSub, Error) { return p.ps, nil }
func (p *fakeMessagingProviderBean) Publisher(_ string) (messaging.Publisher, Error) {
	return p.ps, nil
}

func (p *fakeMessagingProviderBean) Subscriber(_ string) (messaging.Subscriber, Error) {
	return p.ps, nil
}
func (p *fakeMessagingProviderBean) Close() Error { return p.ps.Close() }

var _ messaging.MessagingProvider = &fakeMessagingProviderBean{}

var _ = Describe("Cache Autoconfig", func() {
	It("boots default CacheManager from embedded cache.yaml and applies per-cache YAML overrides", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"instanceId": "node-test",
			"keyPrefix":  "custom:pfx",
			"defaults": map[string]any{
				"policy":          "LRU",
				"customPolicy":    "",
				"maxEntries":      500,
				"maxCost":         1000,
				"shards":          2,
				"ttl":             "3m",
				"tti":             "1m",
				"ttlJitter":       0.1,
				"janitorInterval": "30s",
				"cloneMode":       "DEEP_COPY",
				"codec":           "MSGPACK",
				"compression":     "GZIP",
				"writeMode":       "WRITE_AROUND",
				"failMode":        "FAIL_CLOSED",
				"negativeCache": map[string]any{
					"enabled": true,
					"ttl":     "15s",
				},
				"l2": map[string]any{
					"provider":      "",
					"ttl":           "10m",
					"genRefreshTtl": "5s",
				},
				"writeBehind": map[string]any{
					"bufferSize":    256,
					"batchSize":     16,
					"flushInterval": "50ms",
				},
				"invalidation": map[string]any{
					"mode":                 "MESSAGING",
					"broker":               "events",
					"topic":                "custom:invalidation",
					"propagateWrites":      true,
					"propagateDeletes":     true,
					"propagateClears":      true,
					"propagateEvictions":   true,
					"propagateExpirations": true,
				},
			},
			"caches": map[string]any{
				"sessions": map[string]any{
					"policy":          "FIFO",
					"customPolicy":    "x",
					"maxEntries":      0,
					"maxCost":         0,
					"shards":          1,
					"ttl":             "0s",
					"tti":             "0s",
					"ttlJitter":       0.0,
					"janitorInterval": "0s",
					"negativeCache": map[string]any{
						"enabled": false,
						"ttl":     "0s",
					},
					"l2": map[string]any{
						"provider":      "redis:primary",
						"ttl":           "0s",
						"genRefreshTtl": "0s",
					},
					"writeBehind": map[string]any{
						"bufferSize":    32,
						"batchSize":     8,
						"flushInterval": "10ms",
					},
					"invalidation": map[string]any{
						"mode":                 "NONE",
						"broker":               "default",
						"topic":                "",
						"propagateWrites":      false,
						"propagateDeletes":     false,
						"propagateClears":      false,
						"propagateEvictions":   false,
						"propagateExpirations": false,
					},
				},
				"twoq": map[string]any{
					"policy": "2Q",
				},
				"s3fifo": map[string]any{
					"policy": "S3-FIFO",
				},
			},
		}, "rays.cache")).NotTo(HaveOccurred())

		AddBeamFor(&testClockBean{clk: cachetesting.NewFakeClock(time.Time{})})
		AddBeamFor(&fakeMessagingProviderBean{ps: messaging.NewFakePubSub()})
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		mgr := GetBeamDefaultInstance[CacheManager]()
		Expect(mgr).NotTo(BeNil())
		Expect(mgr.InstanceID()).To(Equal("node-test"))
		Expect(mgr.KeyPrefix()).To(Equal("custom:pfx"))

		defCfg := mgr.ConfigFor("other")
		Expect(defCfg.Policy).To(Equal(EvictionPolicies.LRU))
		Expect(defCfg.MaxEntries).To(Equal(500))
		Expect(defCfg.MaxCost).To(Equal(int64(1000)))
		Expect(defCfg.Shards).To(Equal(2))
		Expect(defCfg.TTL).To(Equal(3 * time.Minute))
		Expect(defCfg.TTI).To(Equal(time.Minute))
		Expect(defCfg.CloneMode).To(Equal(CloneModes.DEEP_COPY))
		Expect(defCfg.Codec).To(Equal(CodecTypes.MSGPACK))
		Expect(defCfg.Compression).To(Equal(CompressionTypes.GZIP))
		Expect(defCfg.WriteMode).To(Equal(WriteModes.WRITE_AROUND))
		Expect(defCfg.FailMode).To(Equal(FailModes.FAIL_CLOSED))
		Expect(defCfg.NegativeCache.Enabled).To(BeTrue())
		Expect(defCfg.Invalidation.Mode).To(Equal(InvalidationModes.MESSAGING))
		Expect(defCfg.Invalidation.Broker).To(Equal("events"))
		Expect(defCfg.Invalidation.Topic).To(Equal("custom:invalidation"))
		Expect(defCfg.Invalidation.PropagateEvictions).To(BeTrue())
		Expect(defCfg.Invalidation.PropagateExpirations).To(BeTrue())

		sessCfg := mgr.ConfigFor("sessions")
		Expect(sessCfg.Invalidation.Mode).To(Equal(InvalidationModes.NONE))
		Expect(sessCfg.Policy).To(Equal(EvictionPolicies.FIFO))
		Expect(sessCfg.CustomPolicy).To(Equal("x"))
		Expect(sessCfg.MaxEntries).To(Equal(0))
		Expect(sessCfg.MaxCost).To(Equal(int64(0)))
		Expect(sessCfg.Shards).To(Equal(1))
		Expect(sessCfg.TTL).To(Equal(time.Duration(0)))
		Expect(sessCfg.TTI).To(Equal(time.Duration(0)))
		Expect(sessCfg.TTLJitter).To(Equal(0.0))
		Expect(sessCfg.JanitorInterval).To(Equal(time.Duration(0)))
		Expect(sessCfg.NegativeCache.Enabled).To(BeFalse())
		Expect(sessCfg.NegativeCache.TTL).To(Equal(time.Duration(0)))
		Expect(sessCfg.L2.Provider).To(Equal("redis:primary"))
		Expect(sessCfg.L2.TTL).To(Equal(time.Duration(0)))
		Expect(sessCfg.L2.GenRefreshTTL).To(Equal(time.Duration(0)))
		Expect(sessCfg.WriteBehind.BufferSize).To(Equal(32))
		Expect(sessCfg.WriteBehind.BatchSize).To(Equal(8))
		Expect(sessCfg.WriteBehind.FlushInterval).To(Equal(10 * time.Millisecond))
		Expect(sessCfg.Invalidation.PropagateWrites).To(BeFalse())
		Expect(sessCfg.Invalidation.PropagateDeletes).To(BeFalse())
		Expect(sessCfg.Invalidation.PropagateClears).To(BeFalse())
		Expect(sessCfg.Invalidation.PropagateEvictions).To(BeFalse())
		Expect(sessCfg.Invalidation.PropagateExpirations).To(BeFalse())

		Expect(mgr.ConfigFor("twoq").Policy).To(Equal(EvictionPolicies.TWO_Q))
		Expect(mgr.ConfigFor("s3fifo").Policy).To(Equal(EvictionPolicies.S3_FIFO))

		c, err := cache.GetCache[string, string](mgr, "other")
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Set(context.Background(), "a", "b")).NotTo(HaveOccurred())

		Expect(GetContainer().Shutdown()).NotTo(HaveOccurred())
	})

	It("disables CacheManager when rays.cache.enabled is false and propagates bus subscribe error", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"enabled": false,
		}, "rays.cache")).NotTo(HaveOccurred())
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		Expect(GetContainer().FindBeams(reflect.TypeFor[CacheManager]())).To(BeEmpty())

		// Direct hook PreDestroy with empty Optional[CacheManager] is a no-op
		hook := &autoconfig.CacheLifecycleHook{}
		Expect(hook.PreDestroy()).NotTo(HaveOccurred())
	})

	It("fails initialization when InvalidationBus.Subscribe returns an error", func() {
		GetContainer().EnableScanning()
		bus := cachetesting.NewRecordingInvalidationBus(false)
		bus.SetSubscribeError(NewCacheError(CacheErrorName, "sub failed"))
		AddBeamFor(&failingBusBean{bus: bus})
		Expect(GetContainer().Initialize()).To(HaveOccurred())
	})

	It("rejects invalid enum values and invalid CacheConfig fields in defaults and named cache configs", func() {
		invalidConfigs := []map[string]any{
			{"defaults": map[string]any{"policy": "NO_SUCH_POLICY"}},
			{"defaults": map[string]any{"cloneMode": "NO_SUCH_CLONE"}},
			{"defaults": map[string]any{"codec": "NO_SUCH_CODEC"}},
			{"defaults": map[string]any{"compression": "NO_SUCH_COMP"}},
			{"defaults": map[string]any{"writeMode": "NO_SUCH_WRITE"}},
			{"defaults": map[string]any{"failMode": "NO_SUCH_FAIL"}},
			{"defaults": map[string]any{"invalidation": map[string]any{"mode": "NO_SUCH_MODE"}}},
			{"defaults": map[string]any{"shards": 0}},
			{"caches": map[string]any{"bad": map[string]any{"policy": "NO_SUCH_POLICY"}}},
			{"caches": map[string]any{"bad": map[string]any{"invalidation": map[string]any{"mode": "NO_SUCH_MODE"}}}},
			{"caches": map[string]any{"bad": map[string]any{"shards": 0}}},
		}
		for _, cfgMap := range invalidConfigs {
			GetContainer().Reset()
			GetContainer().EnableScanning()
			Expect(GetContainer().LoadConfigAt(cfgMap, "rays.cache")).NotTo(HaveOccurred())
			Expect(GetContainer().Initialize()).To(HaveOccurred())
		}
	})
})
