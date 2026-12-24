package eviction_test

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	"github.com/BeamFoundry/rays-cache/pkg/eviction"
	cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
)

func TestEviction(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Eviction Suite")
}

var _ = Describe("Eviction Policies", func() {
	Describe("Registry", func() {
		It("builds all 7 built-in policies and rejects invalid policies", func() {
			clk := cachetesting.NewFakeClock(time.Time{})
			for _, pt := range []EvictionPolicyType{
				EvictionPolicies.SIEVE,
				EvictionPolicies.FIFO,
				EvictionPolicies.LIFO,
				EvictionPolicies.RANDOM,
				EvictionPolicies.LRU,
				EvictionPolicies.MRU,
				EvictionPolicies.TLRU,
			} {
				p, err := eviction.New[string](pt, "", 16, clk)
				Expect(err).NotTo(HaveOccurred())
				Expect(p.Name()).To(Equal(pt.String()))
			}

			// Nil clock defaults cleanly
			p, err := eviction.New[string](EvictionPolicies.TLRU, "", 8, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(p).NotTo(BeNil())

			// Zero enum value defaults to SIEVE
			var defaultPol EvictionPolicyType
			p, err = eviction.New[string](defaultPol, "", 8, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(p.Name()).To(Equal("SIEVE"))

			// Custom registration & validation
			Expect(eviction.RegisterCustomPolicy("", func(int, Clock) any { return nil })).To(HaveOccurred())
			Expect(eviction.RegisterCustomPolicy("custom", nil)).To(HaveOccurred())

			Expect(eviction.RegisterCustomPolicy("myfifo", func(capacity int, _ Clock) any {
				return eviction.NewFIFO[string](capacity)
			})).NotTo(HaveOccurred())
			defer eviction.UnregisterCustomPolicy("myfifo")

			cp, err := eviction.New[string](EvictionPolicies.SIEVE, "MYFIFO", 8, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(cp.Name()).To(Equal("FIFO"))

			// Wrong generic type from custom factory
			_, err = eviction.New[int](EvictionPolicies.SIEVE, "myfifo", 8, nil)
			Expect(err).To(HaveOccurred())

			// Unregistered custom name
			_, err = eviction.New[string](EvictionPolicies.SIEVE, "doesnotexist", 8, nil)
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("FIFO & LIFO", func() {
		It("evicts oldest in FIFO and newest in LIFO", func() {
			fifo := eviction.NewFIFO[string](4)
			_, ok := fifo.Evict()
			Expect(ok).To(BeFalse())

			fifo.OnAdd("a", 1, time.Time{})
			fifo.OnAdd("a", 1, time.Time{}) // duplicate add is idempotent
			fifo.OnAdd("b", 1, time.Time{})
			fifo.OnAdd("c", 1, time.Time{})
			fifo.OnAccess("a")
			fifo.OnUpdate("a", 2, time.Time{})
			Expect(fifo.Len()).To(Equal(3))

			v, ok := fifo.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			fifo.OnRemove("c")
			fifo.OnRemove("missing")
			Expect(fifo.Len()).To(Equal(1))

			fifo.Clear()
			Expect(fifo.Len()).To(Equal(0))

			lifo := eviction.NewLIFO[string](4)
			lifo.OnAdd("a", 1, time.Time{})
			lifo.OnAdd("b", 1, time.Time{})
			lifo.OnAdd("c", 1, time.Time{})
			v, ok = lifo.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c"))
			lifo.OnRemove("a") // unlink tail
			Expect(lifo.Len()).To(Equal(1))
			lifo.OnRemove("b") // unlink sole element
			Expect(lifo.Len()).To(Equal(0))
		})
	})

	Describe("Random", func() {
		It("adds, removes, evicts, and clears in O(1)", func() {
			r := eviction.NewRandom[string](4)
			_, ok := r.Evict()
			Expect(ok).To(BeFalse())

			r.OnAdd("a", 1, time.Time{})
			r.OnAdd("a", 1, time.Time{})
			r.OnAdd("b", 1, time.Time{})
			r.OnAdd("c", 1, time.Time{})
			r.OnAccess("a")
			r.OnUpdate("b", 2, time.Time{})
			Expect(r.Len()).To(Equal(3))

			r.OnRemove("a") // swap with last
			r.OnRemove("missing")
			Expect(r.Len()).To(Equal(2))

			v, ok := r.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(BeElementOf("b", "c"))
			Expect(r.Len()).To(Equal(1))

			r.Clear()
			Expect(r.Len()).To(Equal(0))
		})
	})

	Describe("LRU & MRU", func() {
		It("evicts least recently used in LRU and most recently used in MRU", func() {
			lru := eviction.NewLRU[string](4)
			_, ok := lru.Evict()
			Expect(ok).To(BeFalse())

			lru.OnAdd("a", 1, time.Time{})
			lru.OnAdd("b", 1, time.Time{})
			lru.OnAdd("c", 1, time.Time{})
			lru.OnAccess("a")                 // order: a, c, b
			lru.OnAccess("a")                 // already head (no-op)
			lru.OnAdd("b", 1, time.Time{})    // duplicate add promotes b: b, a, c
			lru.OnUpdate("c", 2, time.Time{}) // c, b, a
			Expect(lru.Len()).To(Equal(3))

			v, ok := lru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			lru.OnRemove("b") // unlink middle/tail
			lru.OnRemove("missing")
			Expect(lru.Len()).To(Equal(1))
			lru.Clear()
			Expect(lru.Len()).To(Equal(0))

			mru := eviction.NewMRU[string](4)
			mru.OnAdd("a", 1, time.Time{})
			mru.OnAdd("b", 1, time.Time{})
			mru.OnAccess("a") // head is a
			v, ok = mru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))
		})
	})

	Describe("TLRU", func() {
		It("evicts earliest expired entry before falling back to LRU", func() {
			clk := cachetesting.NewFakeClock(time.Time{})
			tlru := eviction.NewTLRU[string](4, clk)
			_, ok := tlru.Evict()
			Expect(ok).To(BeFalse())

			now := clk.Now()
			tlru.OnAdd("long", 1, now.Add(10*time.Minute))
			tlru.OnAdd("short", 1, now.Add(1*time.Minute))
			tlru.OnAdd("noexp", 1, time.Time{})
			tlru.OnAccess("short") // most recently used, but expires soonest

			// Before expiration, evicts LRU ("long")
			v, ok := tlru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("long"))

			// Re-add another entry with later expiry, then advance past "short"
			tlru.OnAdd("later", 1, now.Add(5*time.Minute))
			tlru.OnUpdate("noexp", 1, now.Add(2*time.Minute)) // add to heap
			tlru.OnUpdate("later", 1, now.Add(6*time.Minute)) // fix in heap
			tlru.OnUpdate("later", 1, time.Time{})            // remove from heap
			tlru.OnAdd("noexp", 1, now.Add(3*time.Minute))    // duplicate add updates expiry
			tlru.OnUpdate("missing", 1, time.Time{})

			clk.Advance(90 * time.Second) // "short" is now expired
			v, ok = tlru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("short"))

			tlru.OnRemove("noexp")
			tlru.OnRemove("missing")
			Expect(tlru.Len()).To(Equal(1))

			tlru.Clear()
			Expect(tlru.Len()).To(Equal(0))

			// Verify nil clock fallback works
			tlruSys := eviction.NewTLRU[string](2, nil)
			Expect(tlruSys.Name()).To(Equal("TLRU"))
		})
	})

	Describe("SIEVE", func() {
		It("uses lazy visited bit and hand sweep without moving accessed nodes", func() {
			sieve := eviction.NewSIEVE[string](4)
			_, ok := sieve.Evict()
			Expect(ok).To(BeFalse())

			// Queue order head->tail: c, b, a
			sieve.OnAdd("a", 1, time.Time{})
			sieve.OnAdd("b", 1, time.Time{})
			sieve.OnAdd("c", 1, time.Time{})
			sieve.OnAdd("a", 1, time.Time{})    // duplicate sets visited=true
			sieve.OnUpdate("c", 2, time.Time{}) // sets visited=true

			// Hand starts at tail (a). a is visited -> clear visited, move to b (unvisited) -> evict b!
			v, ok := sieve.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))

			// Hand is now at c (visited). Evict clears c, wraps around to tail (a, unvisited) -> evict a!
			v, ok = sieve.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// Re-add d and access c, then remove element at hand
			sieve.OnAdd("d", 1, time.Time{})
			sieve.OnAccess("c")
			// Queue: d, c; evict should clear c, evict d (hand becomes nil)
			v, ok = sieve.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("d"))

			// Add e, f so hand points to a node, then remove hand node explicitly
			sieve.OnAdd("e", 1, time.Time{})
			sieve.OnAdd("f", 1, time.Time{})
			_, _ = sieve.Evict() // sets hand
			sieve.OnRemove("e")
			sieve.OnRemove("missing")
			sieve.Clear()
			Expect(sieve.Len()).To(Equal(0))
		})
	})
})
