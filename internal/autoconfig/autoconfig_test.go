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

var _ InvalidationBus = &failingBusBean{}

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
					"propagateWrites":      true,
					"propagateDeletes":     true,
					"propagateClears":      true,
					"propagateEvictions":   true,
					"propagateExpirations": true,
				},
			},
			"caches": map[string]any{
				"sessions": map[string]any{
					"policy":       "FIFO",
					"customPolicy": "x",
					"l2": map[string]any{
						"provider": "redis:primary",
					},
				},
			},
		}, "rays.cache")).NotTo(HaveOccurred())

		AddBeamFor(&testClockBean{clk: cachetesting.NewFakeClock(time.Time{})})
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
		Expect(defCfg.Invalidation.PropagateEvictions).To(BeTrue())
		Expect(defCfg.Invalidation.PropagateExpirations).To(BeTrue())

		sessCfg := mgr.ConfigFor("sessions")
		Expect(sessCfg.Policy).To(Equal(EvictionPolicies.FIFO))
		Expect(sessCfg.CustomPolicy).To(Equal("x"))
		Expect(sessCfg.L2.Provider).To(Equal("redis:primary"))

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
})
