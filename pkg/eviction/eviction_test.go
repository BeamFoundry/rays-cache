package eviction_test

import (
	"fmt"
	"math"
	"sync/atomic"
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

var panicStringerCalls atomic.Int64

type panicStringerKey struct {
	ID int
}

func (panicStringerKey) String() string {
	panicStringerCalls.Add(1)
	panic("String() must not be called by eviction policy")
}

var _ = Describe("Eviction Policies", func() {
	Describe("Registry", func() {
		It("builds all 17 built-in policies and rejects invalid policies", func() {
			clk := cachetesting.NewFakeClock(time.Time{})
			for _, pt := range []EvictionPolicyType{
				EvictionPolicies.SIEVE,
				EvictionPolicies.FIFO,
				EvictionPolicies.LIFO,
				EvictionPolicies.RANDOM,
				EvictionPolicies.LRU,
				EvictionPolicies.MRU,
				EvictionPolicies.TLRU,
				EvictionPolicies.CLOCK,
				EvictionPolicies.CLOCK_PRO,
				EvictionPolicies.LFU,
				EvictionPolicies.LFUDA,
				EvictionPolicies.SLRU,
				EvictionPolicies.TWO_Q,
				EvictionPolicies.ARC,
				EvictionPolicies.CAR,
				EvictionPolicies.W_TINYLFU,
				EvictionPolicies.S3_FIFO,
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

	Describe("CLOCK & CLOCK-Pro", func() {
		It("gives accessed entries a second chance in CLOCK", func() {
			c := eviction.NewClock[string](4)
			_, ok := c.Evict()
			Expect(ok).To(BeFalse())

			c.OnAdd("a", 1, time.Time{})
			c.OnAdd("b", 1, time.Time{})
			c.OnAdd("c", 1, time.Time{})
			c.OnAdd("a", 1, time.Time{})    // duplicate sets ref=true
			c.OnAccess("b")                 // ref=true
			c.OnUpdate("a", 2, time.Time{}) // ref=true
			Expect(c.Len()).To(Equal(3))

			// Hand is at "a" (ref=true) -> clears a, clears b, evicts c!
			v, ok := c.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c"))

			// Remove current hand and non-hand and sole element
			c.OnRemove("missing")
			c.OnRemove("b")
			c.OnRemove("a")
			Expect(c.Len()).To(Equal(0))

			c.OnAdd("x", 1, time.Time{})
			c.Clear()
			Expect(c.Len()).To(Equal(0))
		})

		It("adapts hot/cold boundary with non-resident ghost tests in CLOCK-Pro", func() {
			cp := eviction.NewClockPro[string](3)
			_, ok := cp.Evict()
			Expect(ok).To(BeFalse())

			cp.OnAdd("a", 1, time.Time{})
			cp.OnAdd("b", 1, time.Time{})
			cp.OnAdd("c", 1, time.Time{})
			cp.OnAdd("a", 1, time.Time{}) // duplicate sets ref=true
			cp.OnAccess("b")
			cp.OnUpdate("b", 2, time.Time{})
			Expect(cp.Len()).To(Equal(3))

			// Evict promotes referenced in-test cold entries (a, b) to HOT and evicts unreferenced c -> ghost!
			v, ok := cp.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c"))

			// Re-adding ghost "c" triggers test hit -> increases coldTarget & promotes c to HOT!
			cp.OnAdd("c", 1, time.Time{})
			// Access all resident hot items so runHandHot clears ref bits before demoting one to cold
			cp.OnAccess("a")
			cp.OnAccess("b")
			cp.OnAccess("c")
			// Now all entries are HOT (coldCount == 0), so Evict invokes runHandHot -> demotes to cold (inTest=false) -> evicts!
			v, ok = cp.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(BeElementOf("a", "b", "c"))

			// Push several cold entries to trigger ghost overflow & runHandTest
			for i := range 8 {
				k := fmt.Sprintf("cold-%d", i)
				cp.OnAdd(k, 1, time.Time{})
				_, ok = cp.Evict()
				Expect(ok).To(BeTrue())
			}

			// Trigger non-inTest cold second-chance + ghost cleanup in runHandHot + OnRemove on hot/cold/ghost/sole
			cp2 := eviction.NewClockPro[string](2)
			cp2.OnAdd("h1", 1, time.Time{})
			cp2.OnAccess("h1")
			cp2.OnAdd("c1", 1, time.Time{})
			v, ok = cp2.Evict() // promotes h1 to HOT, evicts c1 -> ghost
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c1"))
			// Now h1 is HOT, c1 is ghost; Evict runs runHandHot which prunes c1 ghost & demotes h1 to cold (inTest=false)
			cp2.OnRemove("c1") // remove ghost explicitly first on another instance
			cp2.OnAdd("c2", 1, time.Time{})
			_, _ = cp2.Evict() // c2 -> ghost
			// Now h1 is HOT, c2 is ghost, coldCount == 0 -> Evict runs runHandHot which skips/prunes ghost & demotes h1
			cp2.OnAccess("h1")
			v, ok = cp2.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("h1"))

			// Test non-inTest cold with ref=true (second chance) and OnRemove of hot, cold, sole, missing
			cp3 := eviction.NewClockPro[string](2)
			cp3.OnAdd("x", 1, time.Time{})
			cp3.OnRemove("missing")
			cp3.OnRemove("x") // sole element removal
			Expect(cp3.Len()).To(Equal(0))

			cp3.OnAdd("k1", 1, time.Time{})
			cp3.OnAdd("k2", 1, time.Time{})
			cp3.OnAdd("k3", 1, time.Time{})
			cp3.OnAccess("k1")
			_, _ = cp3.Evict() // promotes k1 to hot, evicts k2 to ghost
			_, _ = cp3.Evict() // evicts k3 to ghost
			cp3.OnAdd("k4", 1, time.Time{})
			_, _ = cp3.Evict() // ghost overflow calls runHandTest (clears inTest on cold if present)
			cp3.OnRemove("k1") // remove hot
			cp3.OnAdd("k5", 1, time.Time{})
			cp3.OnRemove("k5") // remove cold
			cp3.Clear()
			Expect(cp3.Len()).To(Equal(0))

			// Exercise cold inTest=false with ref=true (non-test second chance) and runHandTest clearing inTest on cold
			cp4 := eviction.NewClockPro[string](2)
			cp4.OnAdd("p1", 1, time.Time{})
			cp4.OnAccess("p1")
			cp4.OnAdd("p2", 1, time.Time{})
			_, _ = cp4.Evict() // p1 promoted to HOT, p2 evicted to ghost
			cp4.OnAdd("p3", 1, time.Time{})
			cp4.OnAdd("p4", 1, time.Time{})
			_, _ = cp4.Evict() // p3 evicted to ghost (ghostCount=2)
			_, _ = cp4.Evict() // p4 evicted to ghost -> ghostCount=3 > cap(2) -> runHandTest!
			// Also hit runHandTest while a cold inTest entry sits ahead of ghost
			cp5 := eviction.NewClockPro[string](2)
			cp5.OnAdd("a", 1, time.Time{})
			cp5.OnAdd("b", 1, time.Time{})
			cp5.OnAdd("c", 1, time.Time{})
			cp5.OnAdd("d", 1, time.Time{})
			_, _ = cp5.Evict() // a -> ghost
			_, _ = cp5.Evict() // b -> ghost
			_, _ = cp5.Evict() // c -> ghost -> ghostCount=3 > 2 -> runHandTest sees d (cold inTest) or ghosts
			cp5.OnAccess("d")  // d is now non-inTest cold with ref=true -> second chance!
			v, ok = cp5.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("d"))

			// Exercise runHandHot skipping cpCold and runHandTest clearing inTest on a cpCold page
			cp6 := eviction.NewClockPro[string](2)
			cp6.OnAdd("a", 1, time.Time{})
			cp6.OnAdd("b", 1, time.Time{})
			cp6.OnAdd("c", 1, time.Time{})
			cp6.OnAdd("d", 1, time.Time{})
			cp6.OnAccess("a")
			cp6.OnAccess("b")
			cp6.OnAccess("c")
			_, _ = cp6.Evict() // promotes a,b,c (demoting a,b to cold), evicts d->ghost; handHot=c(hot), handTest=a(cold)
			// Advance handHot past c(ref=1) and d(ghost) to demote a and leave handHot on b(cold)
			cp6.OnAdd("e", 1, time.Time{}) // inserted before handHot=c
			cp6.OnAccess("c")
			cp6.OnAccess("a")
			cp6.OnAccess("e")
			_, _ = cp6.Evict() // a->hot (demotes a, handHot=b(cold)), b->cold evicted; next Evict runs runHandHot from b(cold)!
			cp6.OnAdd("f", 1, time.Time{})
			cp6.OnAccess("f")
			_, _ = cp6.Evict()

			// Specifically position fresh cpCold(inTest=true) right after handTest and before a ghost
			cp7 := eviction.NewClockPro[string](2)
			cp7.OnAdd("h", 1, time.Time{})
			cp7.OnAdd("g1", 1, time.Time{})
			cp7.OnAdd("g2", 1, time.Time{})
			cp7.OnAdd("g3", 1, time.Time{})
			cp7.OnAdd("g4", 1, time.Time{})
			cp7.OnAccess("h")
			cp7.OnAccess("g2")
			_, _ = cp7.Evict()                 // h->hot, g1->ghost (ghost=1)
			_, _ = cp7.Evict()                 // g2->hot (demotes h, handHot=g1, handTest=h), g3->ghost (ghost=2, handCold=g4)
			cp7.OnAdd("fresh", 1, time.Time{}) // inserted before handHot=g1, right after handTest=h!
			_, _ = cp7.Evict()                 // g4->ghost (ghost=3 > cap=2) -> runHandTest visits h, then fresh(cpCold,inTest)!

			// Regression: ghost hit must decrement ghostCount so subsequent ghosts are retained within budget
			cpGhost := eviction.NewClockPro[string](2)
			cpGhost.OnAdd("a", 1, time.Time{})
			cpGhost.OnAdd("b", 1, time.Time{})
			v, ok = cpGhost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))
			cpGhost.OnAdd("a", 1, time.Time{}) // ghost hit: promotes a to HOT and decrements ghostCount back to 0
			v, ok = cpGhost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))
			cpGhost.OnAdd("b", 1, time.Time{}) // ghost hit: promotes b to HOT and decrements ghostCount back to 0
			cpGhost.OnAdd("c", 1, time.Time{})
			v, ok = cpGhost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c")) // c becomes a ghost (ghostCount=1 <= cap=2), NOT discarded!
			cpGhost.OnAdd("c", 1, time.Time{})
			// If c was retained as a ghost, re-adding c promoted it to HOT, so an unaccessed cold "d" is evicted first
			cpGhost.OnAdd("d", 1, time.Time{})
			v, ok = cpGhost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("d"))
		})
	})

	Describe("LFU & LFUDA", func() {
		It("evicts lowest frequency with LRU tie-breaking in O(1) LFU", func() {
			lfu := eviction.NewLFU[string](4)
			_, ok := lfu.Evict()
			Expect(ok).To(BeFalse())

			lfu.OnAdd("a", 1, time.Time{})
			lfu.OnAdd("b", 1, time.Time{})
			lfu.OnAdd("c", 1, time.Time{})
			lfu.OnAdd("a", 1, time.Time{})    // freq(a) = 2
			lfu.OnAccess("a")                 // freq(a) = 3
			lfu.OnUpdate("b", 2, time.Time{}) // freq(b) = 2
			lfu.OnAccess("missing")
			Expect(lfu.Len()).To(Equal(3))

			// c has freq 1 -> evicted first
			v, ok := lfu.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c"))

			// Add d (freq 1) when bucketHead has freq 2 -> inserts new freq=1 bucket at head
			lfu.OnAdd("d", 1, time.Time{})
			// Access d once -> joins existing freq=2 bucket with b (removes freq=1 bucket)
			lfu.OnAccess("d")
			// Access b once -> joins existing freq=3 bucket with a (removes freq=2? no, d is still in freq=2)
			lfu.OnAccess("b")
			lfu.OnRemove("d") // removes freq=2 bucket in middle
			lfu.OnRemove("a") // removes highest-freq entry
			lfu.OnRemove("b") // removes freq=3 tail bucket (b.next == nil)
			lfu.OnRemove("missing")
			Expect(lfu.Len()).To(Equal(0))

			lfu.OnAdd("z", 1, time.Time{})
			lfu.Clear()
			Expect(lfu.Len()).To(Equal(0))
		})

		It("ages global priority on eviction in LFUDA so stale hot keys can be replaced", func() {
			lfuda := eviction.NewLFUDA[string](4)
			_, ok := lfuda.Evict()
			Expect(ok).To(BeFalse())

			lfuda.OnAdd("staleHot", 1, time.Time{})
			lfuda.OnAdd("staleHot", 1, time.Time{}) // freq=2, prio=2
			lfuda.OnAccess("staleHot")              // freq=3, prio=3
			lfuda.OnAdd("cold", 1, time.Time{})     // freq=1, prio=1
			lfuda.OnAdd("cold2", 1, time.Time{})    // freq=1, prio=1 (higher seq)
			lfuda.OnAccess("missing")
			Expect(lfuda.Len()).To(Equal(3))

			// cold (prio=1, lower seq) evicted before cold2 (prio=1, higher seq) -> age becomes 1
			v, ok := lfuda.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("cold"))

			// Bump cold2 twice (prio = 3 + age(1) = 4), then evict staleHot (prio=3)!
			lfuda.OnUpdate("cold2", 2, time.Time{})
			lfuda.OnAccess("cold2")
			v, ok = lfuda.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("staleHot"))

			lfuda.OnRemove("cold2")
			lfuda.OnRemove("missing")
			Expect(lfuda.Len()).To(Equal(0))

			lfuda.OnAdd("x", 1, time.Time{})
			lfuda.Clear()
			Expect(lfuda.Len()).To(Equal(0))
		})
	})

	Describe("SLRU & 2Q", func() {
		It("promotes accessed items to protected segment and demotes overflow in SLRU", func() {
			slru := eviction.NewSLRU[string](5) // protectedCap = 4
			_, ok := slru.Evict()
			Expect(ok).To(BeFalse())

			slru.OnAdd("a", 1, time.Time{})
			slru.OnAdd("b", 1, time.Time{})
			slru.OnAdd("c", 1, time.Time{})
			slru.OnAdd("d", 1, time.Time{})
			slru.OnAdd("e", 1, time.Time{})
			slru.OnAccess("missing")

			// Promote a, b, c, d to protected, then promote e -> demotes a back to probationary!
			slru.OnAdd("a", 1, time.Time{}) // duplicate promotes a
			slru.OnAccess("b")
			slru.OnUpdate("c", 2, time.Time{})
			slru.OnAccess("d")
			slru.OnAccess("b") // move within protected
			slru.OnAccess("e") // overflows protectedCap(4) -> demotes a to probationary!

			v, ok := slru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// Probationary is now empty -> next Evict falls back to protected tail
			v, ok = slru.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("c"))

			slru.OnAdd("p", 1, time.Time{})
			slru.OnRemove("p") // remove probationary
			slru.OnRemove("b") // remove protected
			slru.OnRemove("missing")
			slru.Clear()
			Expect(slru.Len()).To(Equal(0))

			// Capacity == 0 (unbounded/cost-only) and capacity == 2 (protectedCap clamping)
			slruDyn := eviction.NewSLRU[string](0)
			slruDyn.OnAdd("x", 1, time.Time{})
			slruDyn.OnAccess("x")
			Expect(slruDyn.Len()).To(Equal(1))

			slruSmall := eviction.NewSLRU[string](2)
			slruSmall.OnAdd("x", 1, time.Time{})
			slruSmall.OnAdd("y", 1, time.Time{})
			slruSmall.OnAccess("x")
			slruSmall.OnAccess("y")
			Expect(slruSmall.Len()).To(Equal(2))
		})

		It("uses FIFO admission, ghost A1out, and LRU main queue in 2Q", func() {
			q := eviction.NewTwoQ[string](4) // kin=1, kout=2
			_, ok := q.Evict()
			Expect(ok).To(BeFalse())

			q.OnAdd("a", 1, time.Time{})
			q.OnAdd("b", 1, time.Time{})
			q.OnAdd("a", 1, time.Time{}) // resident in A1in -> no-op access
			Expect(q.Len()).To(Equal(2))

			// Evicts oldest A1in ("a") -> moves to A1out ghost
			v, ok := q.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// Re-adding ghost "a" promotes it directly into Am!
			q.OnAdd("a", 1, time.Time{})
			q.OnUpdate("a", 2, time.Time{}) // moves within Am

			// Add c, d to overflow A1out ghosts beyond kout=2
			q.OnAdd("c", 1, time.Time{})
			q.OnAdd("d", 1, time.Time{})
			q.OnAdd("e", 1, time.Time{})
			_, _ = q.Evict() // b -> ghost
			_, _ = q.Evict() // c -> ghost
			_, _ = q.Evict() // d -> ghost (trims b from A1out)

			// Now a1in has 1 item (e, <= kin=1) and am has 1 item (a) -> evicts from Am ("a")!
			v, ok = q.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// OnRemove across A1in, Am, A1out ghost, and missing
			q.OnAdd("d", 1, time.Time{}) // ghost hit -> Am
			q.OnRemove("e")              // A1in
			q.OnRemove("d")              // Am
			q.OnRemove("c")              // ghost
			q.OnRemove("missing")
			q.Clear()
			Expect(q.Len()).To(Equal(0))
		})
	})

	Describe("ARC & CAR", func() {
		It("adaptively tunes T1/T2 target from B1/B2 ghost hits in ARC", func() {
			arc := eviction.NewARC[string](2)
			_, ok := arc.Evict()
			Expect(ok).To(BeFalse())

			arc.OnAdd("a", 1, time.Time{})
			arc.OnAdd("b", 1, time.Time{})
			arc.OnAdd("a", 1, time.Time{})    // T1 -> T2
			arc.OnAdd("a", 1, time.Time{})    // move within T2
			arc.OnUpdate("a", 2, time.Time{}) // move within T2
			arc.OnAccess("missing")

			// Evict from T1 ("b" -> B1)
			v, ok := arc.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))

			// Ghost hit on B1 ("b"): increases target p, moves b to T2
			arc.OnAdd("b", 1, time.Time{})
			// Access ghost? Evict from T2 ("a" -> B2) since T1 is empty
			v, ok = arc.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))
			arc.OnAccess("a") // non-resident ghost access is no-op

			// Dedicated asymmetric ghost-hit scenarios (capacity=3 so B1/B2 aren't trimmed early)
			arcG := eviction.NewARC[string](3)
			arcG.OnAdd("a", 1, time.Time{})
			arcG.OnAccess("a")              // T2={a}
			_, _ = arcG.Evict()             // B2={a} (size 1)
			arcG.OnAdd("b", 1, time.Time{}) // T1
			arcG.OnAdd("c", 1, time.Time{}) // T1
			_, _ = arcG.Evict()             // B1={b}
			_, _ = arcG.Evict()             // B1={c,b} (size 2 > B2=1)
			arcG.OnAdd("a", 1, time.Time{}) // B2 hit with b2(1) < b1(2) -> delta=2, a->T2
			arcG.OnRemove("b")              // OnRemove on B1 ghost (now B1={c}, size 1)
			arcG.OnAdd("d", 1, time.Time{})
			arcG.OnAccess("d")              // T2={d,a}
			_, _ = arcG.Evict()             // B2={a}
			_, _ = arcG.Evict()             // B2={d,a} (size 2 > B1=1)
			arcG.OnAdd("c", 1, time.Time{}) // B1 hit with b1(1) < b2(2) -> delta=2, c->T2

			// Regression: newly admitted key must not be selected as its own replacement victim in ARC
			arcAdm := eviction.NewARC[string](2)
			arcAdm.OnAdd("a", 1, time.Time{})
			arcAdm.OnAdd("b", 1, time.Time{})
			arcAdm.OnAccess("a") // T2={a}
			arcAdm.OnAccess("b") // T2={b, a}, target=0
			arcAdm.OnAdd("c", 1, time.Time{})
			v, ok = arcAdm.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a")) // replaces pre-admission T2 LRU, retaining incoming "c"!

			// Exercise B1 overflow trimming in Evict (capacity=2, evict 3 T1 items in a row)
			arcB1 := eviction.NewARC[string](2)
			arcB1.OnAdd("k1", 1, time.Time{})
			arcB1.OnAdd("k2", 1, time.Time{})
			arcB1.OnAdd("k3", 1, time.Time{})
			_, _ = arcB1.Evict()
			_, _ = arcB1.Evict()
			_, _ = arcB1.Evict() // b1.size=3 > 2 -> trims k1!

			// Exercise B1/B2 overflow trimming in Evict and brand-new OnAdd ghost trimming
			arc2 := eviction.NewARC[string](2)
			for i := range 6 {
				k := fmt.Sprintf("t1-%d", i)
				arc2.OnAdd(k, 1, time.Time{})
				_, _ = arc2.Evict()
			}
			for i := range 6 {
				k := fmt.Sprintf("t2-%d", i)
				arc2.OnAdd(k, 1, time.Time{})
				arc2.OnAccess(k)
				_, _ = arc2.Evict()
			}
			// Trigger brand-new OnAdd when t1+t2+b1+b2 >= 2*c and b1 == 0
			arc2.Clear()
			arc2.OnAdd("m1", 1, time.Time{})
			arc2.OnAccess("m1")
			arc2.OnAdd("m2", 1, time.Time{})
			arc2.OnAccess("m2")
			_, _ = arc2.Evict() // m1 -> B2
			_, _ = arc2.Evict() // m2 -> B2
			arc2.OnAdd("m3", 1, time.Time{})
			arc2.OnAccess("m3")
			arc2.OnAdd("m4", 1, time.Time{})
			arc2.OnAccess("m4")
			arc2.OnAdd("m5", 1, time.Time{}) // trims B2 tail!

			// OnRemove across T1, T2, B1, B2, missing
			arc2.OnRemove("m5") // T1
			arc2.OnRemove("m4") // T2
			arc2.OnRemove("m2") // B2
			arc2.OnRemove("missing")
			Expect(arc2.Len()).To(Equal(1))
			arc2.Clear()
			Expect(arc2.Len()).To(Equal(0))
		})

		It("combines Clock reference bits with ARC ghost adaptation in CAR", func() {
			car := eviction.NewCAR[string](2)
			_, ok := car.Evict()
			Expect(ok).To(BeFalse())

			car.OnAdd("a", 1, time.Time{})
			car.OnAdd("b", 1, time.Time{})
			car.OnAdd("a", 1, time.Time{})    // resident duplicate sets ref=true
			car.OnUpdate("a", 2, time.Time{}) // sets ref=true
			Expect(car.Len()).To(Equal(2))

			// Hand at a (ref=true) -> moves a to T2 with ref=false; next is b (ref=false) -> evicts b to B1!
			v, ok := car.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))

			// Access a in T2 -> ref=true; Evict clears a's ref then evicts a to B2!
			car.OnAccess("a")
			v, ok = car.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// Dedicated asymmetric ghost-hit scenarios (capacity=3 so B1/B2 aren't trimmed early)
			carG := eviction.NewCAR[string](3)
			carG.OnAdd("a", 1, time.Time{})
			carG.OnAccess("a")              // T1 ref=true
			_, _ = carG.Evict()             // a->T2(ref=false), then a->B2 (B2=1)
			carG.OnAdd("b", 1, time.Time{}) // T1
			carG.OnAdd("c", 1, time.Time{}) // T1
			_, _ = carG.Evict()             // B1={b}
			_, _ = carG.Evict()             // B1={c,b} (B1=2 > B2=1)
			carG.OnAdd("a", 1, time.Time{}) // B2 hit with b2(1) < b1(2) -> delta=2, a->T2
			carG.OnRemove("b")              // OnRemove B1 ghost (B1={c}, size 1)
			carG.OnAdd("d", 1, time.Time{})
			carG.OnAccess("d")              // T1 ref=true
			_, _ = carG.Evict()             // d->T2, a->B2
			_, _ = carG.Evict()             // d->B2 (B2=2 > B1=1)
			carG.OnAdd("c", 1, time.Time{}) // B1 hit with b1(1) < b2(2) -> delta=2, c->T2
			carG.OnRemove("d")              // OnRemove B2 ghost

			// Regression: newly admitted key (and ghost-promoted key) must not be evicted as its own victim in CAR
			carAdm := eviction.NewCAR[string](2)
			carAdm.OnAdd("a", 1, time.Time{})
			carAdm.OnAdd("b", 1, time.Time{})
			carAdm.OnAccess("a")
			carAdm.OnAccess("b")
			carAdm.OnAdd("c", 1, time.Time{})
			v, ok = carAdm.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a")) // promotes a,b to T2 and evicts a, retaining incoming "c"!
			// Ghost hit on "a" (promoted to T2) followed immediately by Evict must not evict "a"
			carAdm.OnAdd("a", 1, time.Time{})
			v, ok = carAdm.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).NotTo(Equal("a"))

			// Exercise B1 overflow trimming in Evict (capacity=2, evict 3 T1 items in a row)
			carB1 := eviction.NewCAR[string](2)
			carB1.OnAdd("k1", 1, time.Time{})
			carB1.OnAdd("k2", 1, time.Time{})
			carB1.OnAdd("k3", 1, time.Time{})
			_, _ = carB1.Evict()
			_, _ = carB1.Evict()
			_, _ = carB1.Evict() // b1.size=3 > 2 -> trims k1!

			// Exercise B1/B2 overflow trimming and brand-new OnAdd ghost trimming
			car2 := eviction.NewCAR[string](2)
			for i := range 6 {
				k := fmt.Sprintf("c1-%d", i)
				car2.OnAdd(k, 1, time.Time{})
				_, _ = car2.Evict()
			}
			for i := range 6 {
				k := fmt.Sprintf("c2-%d", i)
				car2.OnAdd(k, 1, time.Time{})
				car2.OnAccess(k)
				_, _ = car2.Evict()
			}
			car2.Clear()
			car2.OnAdd("r1", 1, time.Time{})
			car2.OnAccess("r1")
			car2.OnAdd("r2", 1, time.Time{})
			car2.OnAccess("r2")
			car2.OnAdd("r3", 1, time.Time{})
			_, _ = car2.Evict() // r1,r2 -> T2, r3 -> B1
			car2.OnRemove("r3") // B1 empty
			_, _ = car2.Evict() // r1 -> B2
			_, _ = car2.Evict() // r2 -> B2
			car2.OnAdd("r4", 1, time.Time{})
			car2.OnAccess("r4")
			car2.OnAdd("r5", 1, time.Time{})
			car2.OnAccess("r5")
			car2.OnAdd("r6", 1, time.Time{}) // trims B2 tail
			_, _ = car2.Evict()              // promotes r4, r5 to T2, evicts r6 -> B1
			car2.OnAdd("r7", 1, time.Time{}) // resident in T1

			// Remove T1, T2, B2, missing
			car2.OnRemove("r7") // T1
			car2.OnRemove("r5") // T2
			car2.OnRemove("r2") // B2
			car2.OnRemove("missing")
			Expect(car2.Len()).To(Equal(1))
			car2.Clear()
			Expect(car2.Len()).To(Equal(0))
		})
	})

	Describe("W-TinyLFU & S3-FIFO", func() {
		It("filters low-frequency window candidates with Count-Min Sketch and SLRU main in W-TinyLFU", func() {
			wt := eviction.NewWTinyLFU[string](5) // windowCap=1, mainCap=4, protectedCap=3
			_, ok := wt.Evict()
			Expect(ok).To(BeFalse())

			// Warm-up fills main probation (a, b, c, d) and window (e)
			for _, k := range []string{"a", "b", "c", "d", "e"} {
				wt.OnAdd(k, 1, time.Time{})
			}
			wt.OnAdd("e", 1, time.Time{}) // duplicate hit in window
			wt.OnAccess("missing")

			// Make probation items hot & promote to protected (triggering protected overflow demotion)
			for _, k := range []string{"a", "b", "c", "d"} {
				for range 4 {
					wt.OnAccess(k)
				}
			}
			wt.OnUpdate("b", 2, time.Time{}) // hit in protected

			// Add one-hit-wonder "cold" to window -> window overflows -> candidate "e" vs mainVictim "a"
			// "e" has lower frequency than "a" -> "e" is rejected directly!
			wt.OnAdd("cold", 1, time.Time{})
			v, ok := wt.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("e"))

			// Now pump "cold" frequency WAY above main victim -> "cold" wins duel and evicts main victim!
			for range 20 {
				wt.OnAccess("cold")
			}
			wt.OnAdd("w2", 1, time.Time{})
			v, ok = wt.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("a"))

			// Exercise TinyLFU duel when probation is empty and mainVictim comes from protected (cap=2 -> win=1, main=1, prot=1)
			wtProt := eviction.NewWTinyLFU[string](2)
			wtProt.OnAdd("p1", 1, time.Time{})
			wtProt.OnAdd("w1", 1, time.Time{}) // p1 promoted to probation
			wtProt.OnAccess("p1")              // p1 promoted to protected (probation empty, main full!)
			for range 10 {
				wtProt.OnAccess("w1")
			}
			wtProt.OnAdd("w2", 1, time.Time{}) // window overflows (size 2 > 1), main full -> duel w1 vs p1(protected)!
			v, ok = wtProt.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("p1"))

			// Exercise direct evictFromWindowOrMain branches (probation, protected, window) and OnRemove on all segments
			wt.OnRemove("cold") // probation
			wt.OnRemove("b")    // protected
			wt.OnRemove("c")
			wt.OnRemove("d")
			wt.OnRemove("missing")
			// Now only w2 is in window (window.size == 1 <= windowCap == 1) -> evicts window.tail
			v, ok = wt.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("w2"))

			// Exercise evictFromWindowOrMain on probation and protected when window <= windowCap
			wt2 := eviction.NewWTinyLFU[string](4)
			wt2.OnAdd("x1", 1, time.Time{})
			wt2.OnAdd("x2", 1, time.Time{}) // x1 promoted to probation
			v, ok = wt2.Evict()             // evicts x1 from probation
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("x1"))

			wt2.OnAdd("x3", 1, time.Time{}) // x2 promoted to probation
			wt2.OnAccess("x2")              // x2 promoted to protected
			v, ok = wt2.Evict()             // evicts x2 from protected
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("x2"))
			wt2.OnRemove("x3") // remove from window

			// Exercise capacity == 0 (cost-only dynamic sizing): preserves TinyLFU admission filter
			wtCost := eviction.NewWTinyLFU[string](0)
			wtCost.OnAdd("only1", 1, time.Time{})
			v, ok = wtCost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("only1"))

			for _, k := range []string{"h1", "h2", "h3", "h4"} {
				wtCost.OnAdd(k, 1, time.Time{})
			}
			for _, k := range []string{"h1", "h2", "h3"} {
				for range 5 {
					wtCost.OnAccess(k)
				}
			}
			wtCost.OnAdd("cold", 1, time.Time{}) // enters window; h4 promoted to probation
			wtCost.OnAccess("h4")
			wtCost.OnAccess("h4")
			// Evict runs TinyLFU duel: "cold" (count 1) loses to hot main victim and is rejected directly!
			v, ok = wtCost.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("cold"))

			// Exercise capacity == 1 (windowCap == 0, mainVictim == nil)
			wt1 := eviction.NewWTinyLFU[string](1)
			wt1.OnAdd("only", 1, time.Time{})
			v, ok = wt1.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("only"))

			// Exercise sketch halving/reset and doorkeeper miss estimate
			wtReset := eviction.NewWTinyLFU[int](20)
			for i := range 400 {
				wtReset.OnAdd(i, 1, time.Time{})
				if wtReset.Len() > 20 {
					_, _ = wtReset.Evict()
				}
			}
			wtReset.Clear()
			Expect(wtReset.Len()).To(Equal(0))

			// Regression: W-TinyLFU hashing must never call user String() methods
			panicStringerCalls.Store(0)
			wtNoCallback := eviction.NewWTinyLFU[panicStringerKey](2)
			wtNoCallback.OnAdd(panicStringerKey{ID: 1}, 1, time.Time{})
			wtNoCallback.OnAdd(panicStringerKey{ID: 2}, 1, time.Time{})
			wtNoCallback.OnAccess(panicStringerKey{ID: 1})
			wtNoCallback.OnAdd(panicStringerKey{ID: 3}, 1, time.Time{})
			evictedKey, ok := wtNoCallback.Evict()
			Expect(ok).To(BeTrue())
			Expect(evictedKey).To(Equal(panicStringerKey{ID: 2}))
			Expect(panicStringerCalls.Load()).To(Equal(int64(0)))

			// Regression: -0.0 and +0.0 inside composite keys accumulate on one sketch identity
			// (other has intermediate freq 4 so separated hashes would let other beat negZero's freq 1)
			type floatCompositeKey struct {
				V float64
			}
			negZero := floatCompositeKey{V: math.Copysign(0, -1)}
			posZero := floatCompositeKey{V: 0}
			other := floatCompositeKey{V: 1}
			challenger := floatCompositeKey{V: 2}
			wtFloat := eviction.NewWTinyLFU[floatCompositeKey](2) // windowCap=1, mainCap=1
			wtFloat.OnAdd(negZero, 1, time.Time{})
			wtFloat.OnAdd(other, 1, time.Time{}) // promotes negZero to probation
			for range 3 {
				wtFloat.OnAccess(other) // other reaches freq 4
			}
			for range 16 {
				wtFloat.OnAccess(posZero) // saturates negZero's sketch counters to max (16)
			}
			wtFloat.OnAdd(challenger, 1, time.Time{}) // window overflows -> duel other (4) vs negZero (16)
			evictedFloat, ok := wtFloat.Evict()
			Expect(ok).To(BeTrue())
			Expect(evictedFloat).To(Equal(other))
		})

		It("uses Small/Main/Ghost FIFO queues with 2-bit frequency counters in S3-FIFO", func() {
			s3 := eviction.NewS3FIFO[string](4) // smallCap=1, ghostCap=4
			_, ok := s3.Evict()
			Expect(ok).To(BeFalse())

			s3.OnAdd("a", 1, time.Time{})
			s3.OnAdd("b", 1, time.Time{})
			s3.OnAdd("c", 1, time.Time{})
			s3.OnAdd("a", 1, time.Time{})    // freq(a)=1
			s3.OnAccess("a")                 // freq(a)=2
			s3.OnUpdate("a", 2, time.Time{}) // freq(a)=3 (capped)
			s3.OnAccess("a")                 // still 3
			Expect(s3.Len()).To(Equal(3))

			// Small tail is a (freq>0) -> promoted to main with freq=0; next small tail is b (freq=0) -> evicted to ghost!
			v, ok := s3.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))

			// Re-adding ghost "b" inserts directly into main!
			s3.OnAdd("b", 1, time.Time{})
			s3.OnAccess("a") // freq(a)=1 in main

			// Small has 1 item (c, <= smallCap=1), main has (b, a) -> Evict checks main tail (a):
			// a has freq=1 -> decrements to 0 and reinserts at front of main; next main tail is b (freq=0) -> evicted!
			v, ok = s3.Evict()
			Expect(ok).To(BeTrue())
			Expect(v).To(Equal("b"))

			// Overflow ghost queue past capacity (4)
			for i := range 6 {
				s3.OnAdd(fmt.Sprintf("g-%d", i), 1, time.Time{})
				_, _ = s3.Evict()
			}

			// OnRemove across small, main, ghost, and missing
			s3.OnAdd("sm", 1, time.Time{})
			s3.OnRemove("sm")      // small
			s3.OnRemove("a")       // main
			s3.OnRemove("g-4")     // ghost (g-5 is in small, g-4 was evicted to ghost)
			s3.OnRemove("missing") // absent
			s3.Clear()
			Expect(s3.Len()).To(Equal(0))
		})
	})
})
