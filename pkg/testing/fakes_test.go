package testing_test

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

func TestTestingFakes(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Testing Fakes Suite")
}

var _ = Describe("Testing Fakes", func() {
	It("controls FakeClock time deterministically", func() {
		clk := cachetesting.NewFakeClock(time.Time{})
		start := clk.Now()
		clk.Advance(5 * time.Second)
		Expect(clk.Now()).To(Equal(start.Add(5 * time.Second)))
		custom := time.Date(2027, 2, 3, 4, 5, 6, 0, time.UTC)
		clk.Set(custom)
		Expect(clk.Now()).To(Equal(custom))
	})

	It("supports FakeL2Store operations, TTL expiry, and error injection", func() {
		ctx := context.Background()
		clk := cachetesting.NewFakeClock(time.Time{})
		store := cachetesting.NewFakeL2Store("", nil)
		Expect(store.Name()).To(Equal("fake:primary"))

		store = cachetesting.NewFakeL2Store("l2", clk)
		missEmpty, err := store.Get(ctx, "never")
		Expect(err).NotTo(HaveOccurred())
		Expect(missEmpty.IsEmpty()).To(BeTrue())
		Expect(store.Set(ctx, "k1", []byte("v1"), 10*time.Second)).NotTo(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k2": []byte("v2"), "k3": []byte("v3")}, 2*time.Second)).NotTo(HaveOccurred())

		got, err := store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.IsPresent()).To(BeTrue())
		entry, _ := got.Get()
		Expect(entry.HasTTL).To(BeTrue())
		Expect(entry.TTL).To(Equal(10 * time.Second))

		store.SetReportTTL(false)
		got, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		entry, _ = got.Get()
		Expect(entry.HasTTL).To(BeFalse())
		store.SetReportTTL(true)

		many, err := store.GetMany(ctx, []string{"k1", "k2", "missing"})
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(HaveLen(2))

		// Advance past k2/k3 expiry
		clk.Advance(3 * time.Second)
		miss, err := store.Get(ctx, "k2")
		Expect(err).NotTo(HaveOccurred())
		Expect(miss.IsEmpty()).To(BeTrue())

		many, err = store.GetMany(ctx, []string{"k1", "k3"})
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(HaveKey("k1"))
		Expect(many).NotTo(HaveKey("k3"))

		Expect(store.Delete(ctx, "k1")).NotTo(HaveOccurred())
		gen, err := store.GetGeneration(ctx, "g")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(0)))
		gen, err = store.BumpGeneration(ctx, "g")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		gets, sets, dels := store.CallCounts()
		Expect(gets).To(BeNumerically(">", 0))
		Expect(sets).To(BeNumerically(">", 0))
		Expect(dels).To(Equal(1))

		// Error injection
		boom := NewCacheError(CacheL2ErrorName, "boom")
		store.SetGetError(boom)
		_, err = store.Get(ctx, "k1")
		Expect(err).To(HaveOccurred())
		_, err = store.GetMany(ctx, []string{"k1"})
		Expect(err).To(HaveOccurred())
		store.SetGetError(nil)

		store.SetSetError(boom)
		Expect(store.Set(ctx, "k1", []byte("x"), 0)).To(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k1": []byte("x")}, 0)).To(HaveOccurred())
		store.SetSetError(nil)

		store.SetDeleteError(boom)
		Expect(store.Delete(ctx, "k1")).To(HaveOccurred())
		store.SetDeleteError(nil)

		store.SetGenError(boom)
		_, err = store.GetGeneration(ctx, "g")
		Expect(err).To(HaveOccurred())
		_, err = store.BumpGeneration(ctx, "g")
		Expect(err).To(HaveOccurred())
		store.SetGenError(nil)

		store.SetCloseError(boom)
		Expect(store.Close()).To(HaveOccurred())
		Expect(store.Closed()).To(BeTrue())
	})

	It("records events on RecordingInvalidationBus and RecordingEventListener", func() {
		ctx := context.Background()
		bus := cachetesting.NewRecordingInvalidationBus(true)
		received := 0
		Expect(bus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error {
			received++
			return nil
		})).NotTo(HaveOccurred())

		ev := &InvalidationEvent{CacheName: "users", Action: InvalidationActions.CLEAR}
		Expect(bus.Publish(ctx, ev)).NotTo(HaveOccurred())
		Expect(received).To(Equal(1))
		Expect(bus.Events()).To(HaveLen(1))
		bus.Reset()
		Expect(bus.Events()).To(BeEmpty())
		bus.SetCloseError(NewCacheError(CacheErrorName, "close fail"))
		Expect(bus.Close()).To(HaveOccurred())
		Expect(bus.Closed()).To(BeTrue())

		// Handler returning error propagates
		boom := NewCacheError(CacheErrorName, "fail")
		Expect(bus.Subscribe(func(_ context.Context, _ *InvalidationEvent) Error {
			return boom
		})).NotTo(HaveOccurred())
		Expect(bus.Publish(ctx, ev)).To(HaveOccurred())

		bus.SetPublishError(boom)
		Expect(bus.Publish(ctx, ev)).To(HaveOccurred())
		bus.SetSubscribeError(boom)
		Expect(bus.Subscribe(nil)).To(HaveOccurred())

		listener := &cachetesting.RecordingEventListener{}
		ce := &CacheEvent{CacheName: "users"}
		listener.OnHit(ctx, ce)
		listener.OnMiss(ctx, ce)
		listener.OnSet(ctx, ce)
		listener.OnEvict(ctx, ce)
		listener.OnDelete(ctx, ce)
		listener.OnClear(ctx, ce)
		listener.OnL2Error(ctx, ce)
		Expect(listener.Hits).To(HaveLen(1))
		Expect(listener.Misses).To(HaveLen(1))
		Expect(listener.Sets).To(HaveLen(1))
		Expect(listener.Evicts).To(HaveLen(1))
		Expect(listener.Deletes).To(HaveLen(1))
		Expect(listener.Clears).To(HaveLen(1))
		Expect(listener.L2Errors).To(HaveLen(1))
	})
})
