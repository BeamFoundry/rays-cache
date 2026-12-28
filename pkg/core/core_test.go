package core_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

func TestCore(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Core Suite")
}

type textKey struct {
	val string
	err bool
}

func (k textKey) MarshalText() ([]byte, error) {
	if k.err {
		return nil, errors.New("marshal boom")
	}
	return []byte("txt:" + k.val), nil
}

type stringerKey struct {
	val string
}

func (k stringerKey) String() string {
	return "str:" + k.val
}

type structKey struct {
	A string
	B int
}

type sameTextKey struct {
	id int
}

func (sameTextKey) MarshalText() ([]byte, error) {
	return []byte("same"), nil
}

var _ = Describe("Core types, config, and key encoding", func() {
	Describe("Error helpers", func() {
		It("creates default and named cache errors", func() {
			e1 := NewCacheError("", "boom", "k", 1)
			Expect(e1.Name()).To(Equal(CacheErrorName))

			e2 := NewCacheError(CacheConfigErrorName, "bad")
			Expect(e2.Name()).To(Equal(CacheConfigErrorName))

			Expect(NewCacheWrappedError(CacheL2ErrorName, nil)).To(Succeed())

			w1 := NewCacheWrappedError("", errors.New("inner"))
			Expect(w1.Name()).To(Equal(CacheErrorName))

			w2 := NewCacheWrappedError(CacheCodecErrorName, errors.New("codec"))
			Expect(w2.Name()).To(Equal(CacheCodecErrorName))
		})
	})

	Describe("CacheConfig validation and options", func() {
		It("validates default config and rejects invalid values", func() {
			cfg := DefaultCacheConfig()
			Expect(cfg.Validate()).NotTo(HaveOccurred())

			bad := cfg
			bad.MaxEntries = -1
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.MaxCost = -1
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.Shards = 0
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.TTL = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.TTI = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.TTLJitter = 1.5
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.TTLJitter = math.NaN()
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.JanitorInterval = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.NegativeCache.TTL = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.L2.TTL = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			bad = cfg
			bad.L2.GenRefreshTTL = -time.Second
			Expect(bad.Validate()).To(HaveOccurred())

			wb := cfg
			wb.WriteMode = WriteModes.WRITE_BEHIND
			Expect(wb.Validate()).NotTo(HaveOccurred())

			bad = wb
			bad.WriteBehind.BufferSize = 0
			Expect(bad.Validate()).To(HaveOccurred())

			bad = wb
			bad.WriteBehind.BatchSize = 0
			Expect(bad.Validate()).To(HaveOccurred())

			bad = wb
			bad.WriteBehind.FlushInterval = 0
			Expect(bad.Validate()).To(HaveOccurred())
		})

		It("evaluates InvalidationConfig.ShouldPropagate for all reasons", func() {
			ic := DefaultCacheConfig().Invalidation
			Expect(ic.Mode).To(Equal(InvalidationModes.AUTO))
			Expect(ic.Broker).To(Equal("default"))
			Expect(ic.ShouldPropagate(InvalidationReasons.WRITE)).To(BeTrue())
			Expect(ic.ShouldPropagate(InvalidationReasons.DELETE)).To(BeTrue())
			Expect(ic.ShouldPropagate(InvalidationReasons.CLEAR)).To(BeTrue())
			Expect(ic.ShouldPropagate(InvalidationReasons.EVICTION)).To(BeFalse())
			Expect(ic.ShouldPropagate(InvalidationReasons.EXPIRED)).To(BeFalse())

			ic.Mode = InvalidationModes.NONE
			Expect(ic.ShouldPropagate(InvalidationReasons.WRITE)).To(BeFalse())
		})

		It("applies entry and cache functional options and adapter funcs", func() {
			eo := ApplyEntryOptions(nil, WithTTL(time.Minute), WithTTI(time.Second), WithCost(42), WithSkipL1(), WithSkipL2())
			Expect(eo.HasTTL).To(BeTrue())
			Expect(eo.TTL).To(Equal(time.Minute))
			Expect(eo.HasTTI).To(BeTrue())
			Expect(eo.TTI).To(Equal(time.Second))
			Expect(eo.Cost).To(Equal(int64(42)))
			Expect(eo.SkipL1).To(BeTrue())
			Expect(eo.SkipL2).To(BeTrue())

			var co CacheOptions[string, string]
			for _, opt := range []CacheOption[string, string]{
				WithConfig[string, string](DefaultCacheConfig()),
				WithEvictionPolicy[string, string](nil),
				WithL2Store[string, string](nil),
				WithDisableL2[string, string](),
				WithCodec[string, string](nil),
				WithWeigher[string, string](WeigherFunc[string, string](func(k, v string) int64 { return int64(len(k) + len(v)) })),
				WithCopier[string, string](CopierFunc[string](func(v string) (string, Error) { return v, nil })),
				WithKeyEncoder[string, string](KeyEncoderFunc[string](func(k string) (string, Error) { return k, nil })),
				WithClock[string, string](SystemClock{}),
				WithEventListeners[string, string](NoopCacheEventListener{}),
				WithInvalidationBus[string, string](nil),
				WithInstanceID[string, string]("node-1"),
				WithKeyPrefix[string, string]("pfx"),
				WithLogger[string, string](nil),
			} {
				opt(&co)
			}
			Expect(co.DisableL2).To(BeTrue())
			Expect(co.InstanceID).To(Equal("node-1"))
			Expect(co.KeyPrefix).To(Equal("pfx"))
			Expect(co.Weigher.Weigh("a", "bc")).To(Equal(int64(3)))
			copied, err := co.Copier.Copy("x")
			Expect(err).NotTo(HaveOccurred())
			Expect(copied).To(Equal("x"))
			ek, err := co.KeyEncoder.EncodeKey("k")
			Expect(err).NotTo(HaveOccurred())
			Expect(ek).To(Equal("k"))
			Expect(co.Clock.Now().IsZero()).To(BeFalse())

			noop := NoopCacheEventListener{}
			ctx := context.Background()
			ev := &CacheEvent{CacheName: "c"}
			noop.OnHit(ctx, ev)
			noop.OnMiss(ctx, ev)
			noop.OnSet(ctx, ev)
			noop.OnEvict(ctx, ev)
			noop.OnDelete(ctx, ev)
			noop.OnClear(ctx, ev)
			noop.OnL2Error(ctx, ev)
		})

		It("computes CacheStatsSnapshot ratios cleanly", func() {
			var empty CacheStatsSnapshot
			Expect(empty.L1HitRatio()).To(Equal(0.0))
			Expect(empty.L2HitRatio()).To(Equal(0.0))
			Expect(empty.OverallHitRatio()).To(Equal(0.0))

			stats := CacheStatsSnapshot{L1Hits: 3, L1Misses: 1, L2Hits: 1, L2Misses: 1}
			Expect(stats.L1HitRatio()).To(BeNumerically("~", 0.75, 0.001))
			Expect(stats.L2HitRatio()).To(BeNumerically("~", 0.5, 0.001))
			Expect(stats.OverallHitRatio()).To(BeNumerically("~", 1.0, 0.001))
		})
	})

	Describe("DefaultKeyEncoder and EncodeArgsKey", func() {
		It("encodes all primitive, interface, and struct key types deterministically", func() {
			Expect(DefaultKeyEncoder[string]{}.EncodeKey("abc")).To(Equal("abc"))
			Expect(DefaultKeyEncoder[int]{}.EncodeKey(-7)).To(Equal("-7"))
			Expect(DefaultKeyEncoder[int8]{}.EncodeKey(8)).To(Equal("8"))
			Expect(DefaultKeyEncoder[int16]{}.EncodeKey(16)).To(Equal("16"))
			Expect(DefaultKeyEncoder[int32]{}.EncodeKey(32)).To(Equal("32"))
			Expect(DefaultKeyEncoder[int64]{}.EncodeKey(64)).To(Equal("64"))
			Expect(DefaultKeyEncoder[uint]{}.EncodeKey(1)).To(Equal("1"))
			Expect(DefaultKeyEncoder[uint8]{}.EncodeKey(2)).To(Equal("2"))
			Expect(DefaultKeyEncoder[uint16]{}.EncodeKey(3)).To(Equal("3"))
			Expect(DefaultKeyEncoder[uint32]{}.EncodeKey(4)).To(Equal("4"))
			Expect(DefaultKeyEncoder[uint64]{}.EncodeKey(5)).To(Equal("5"))
			Expect(DefaultKeyEncoder[uintptr]{}.EncodeKey(6)).To(Equal("6"))
			Expect(DefaultKeyEncoder[bool]{}.EncodeKey(true)).To(Equal("true"))
			f32, err := DefaultKeyEncoder[float32]{}.EncodeKey(1.5)
			Expect(err).NotTo(HaveOccurred())
			Expect(f32).NotTo(BeEmpty())
			f64, err := DefaultKeyEncoder[float64]{}.EncodeKey(2.5)
			Expect(err).NotTo(HaveOccurred())
			Expect(f64).NotTo(BeEmpty())

			// Positive and negative zero encode identically across float32, float64, and named/nested floats
			negZero32 := float32(math.Copysign(0, -1))
			posZero32 := float32(0)
			Expect(DefaultKeyEncoder[float32]{}.EncodeKey(negZero32)).To(Equal("0"))
			Expect(DefaultKeyEncoder[float32]{}.EncodeKey(posZero32)).To(Equal("0"))
			negZero64 := math.Copysign(0, -1)
			Expect(DefaultKeyEncoder[float64]{}.EncodeKey(negZero64)).To(Equal("0"))
			Expect(DefaultKeyEncoder[float64]{}.EncodeKey(0.0)).To(Equal("0"))

			type namedF32 float32
			type namedF64 float64
			nf32Neg, err := DefaultKeyEncoder[namedF32]{}.EncodeKey(namedF32(negZero32))
			Expect(err).NotTo(HaveOccurred())
			nf32Pos, err := DefaultKeyEncoder[namedF32]{}.EncodeKey(namedF32(posZero32))
			Expect(err).NotTo(HaveOccurred())
			Expect(nf32Neg).To(Equal(nf32Pos))
			nf64Neg, err := DefaultKeyEncoder[namedF64]{}.EncodeKey(namedF64(negZero64))
			Expect(err).NotTo(HaveOccurred())
			nf64Pos, err := DefaultKeyEncoder[namedF64]{}.EncodeKey(namedF64(0))
			Expect(err).NotTo(HaveOccurred())
			Expect(nf64Neg).To(Equal(nf64Pos))

			// Pointer keys (top-level and inside structs/interfaces) are rejected by DefaultKeyEncoder
			x := 42
			_, err = DefaultKeyEncoder[*int]{}.EncodeKey(&x)
			Expect(err).To(HaveOccurred())
			_, err = DefaultKeyEncoder[*textKey]{}.EncodeKey(nil)
			Expect(err).To(HaveOccurred())
			type ptrStructKey struct{ P *int }
			_, err = DefaultKeyEncoder[ptrStructKey]{}.EncodeKey(ptrStructKey{P: &x})
			Expect(err).To(HaveOccurred())

			// Interface-typed keys preserve runtime type identity
			ki1, err := DefaultKeyEncoder[any]{}.EncodeKey(int(1))
			Expect(err).NotTo(HaveOccurred())
			ki2, err := DefaultKeyEncoder[any]{}.EncodeKey(int64(1))
			Expect(err).NotTo(HaveOccurred())
			Expect(ki1).NotTo(Equal(ki2))
			knil, err := DefaultKeyEncoder[any]{}.EncodeKey(nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(knil).To(Equal("nil"))
			_, err = DefaultKeyEncoder[any]{}.EncodeKey(&x)
			Expect(err).To(HaveOccurred())

			tk, err := DefaultKeyEncoder[textKey]{}.EncodeKey(textKey{val: "ok"})
			Expect(err).NotTo(HaveOccurred())
			Expect(tk).To(Equal("txt:ok"))

			_, err = DefaultKeyEncoder[textKey]{}.EncodeKey(textKey{err: true})
			Expect(err).To(HaveOccurred())

			sk, err := DefaultKeyEncoder[stringerKey]{}.EncodeKey(stringerKey{val: "s"})
			Expect(err).NotTo(HaveOccurred())
			Expect(sk).To(Equal("str:s"))

			stk, err := DefaultKeyEncoder[structKey]{}.EncodeKey(structKey{A: "x", B: 9})
			Expect(err).NotTo(HaveOccurred())
			Expect(stk).NotTo(BeEmpty())

			type badStructKey struct {
				K textKey
			}
			_, err = DefaultKeyEncoder[badStructKey]{}.EncodeKey(badStructKey{K: textKey{err: true}})
			Expect(err).To(HaveOccurred())
		})

		It("prevents delimiter collisions and handles slices, maps, pointers, time, and hashing", func() {
			k1, err := EncodeArgsKey("find", "a:b", "c")
			Expect(err).NotTo(HaveOccurred())
			k2, err := EncodeArgsKey("find", "a", "b:c")
			Expect(err).NotTo(HaveOccurred())
			Expect(k1).NotTo(Equal(k2))

			n := 5
			var nilPtr *int
			var nilSlice []string
			var nilMap map[string]int
			ts := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)

			complexKey, err := EncodeArgsKey(
				"complex",
				nil,
				true,
				int64(-4),
				uint64(4),
				float64(3.14),
				&n,
				nilPtr,
				[]string{"a", "b"},
				nilSlice,
				map[string]int{"b": 2, "a": 1},
				nilMap,
				ts,
				textKey{val: "m"},
				structKey{A: "hello", B: 1},
			)
			Expect(err).NotTo(HaveOccurred())
			Expect(complexKey).To(HavePrefix("h:"))

			// Error cases inside nested values
			_, err = EncodeArgsKey("bad", make(chan int))
			Expect(err).To(HaveOccurred())
			_, err = EncodeArgsKey("badSlice", []any{textKey{err: true}})
			Expect(err).To(HaveOccurred())
			_, err = EncodeArgsKey("badMapKey", map[textKey]int{{err: true}: 1})
			Expect(err).To(HaveOccurred())
			_, err = EncodeArgsKey("badMapVal", map[string]any{"k": textKey{err: true}})
			Expect(err).To(HaveOccurred())

			longStr := strings.Repeat("x", 200)
			hashed, err := EncodeArgsKey("long", longStr)
			Expect(err).NotTo(HaveOccurred())
			Expect(hashed).To(HavePrefix("h:"))

			// Runtime type identity in EncodeArgsKey
			type myInt int
			a1, err := EncodeArgsKey("q", int(1))
			Expect(err).NotTo(HaveOccurred())
			a2, err := EncodeArgsKey("q", int64(1))
			Expect(err).NotTo(HaveOccurred())
			a3, err := EncodeArgsKey("q", myInt(1))
			Expect(err).NotTo(HaveOccurred())
			Expect(a1).NotTo(Equal(a2))
			Expect(a1).NotTo(Equal(a3))

			var nilIntPtr *int
			var nilStrPtr *string
			tn1, err := EncodeArgsKey("tn", nilIntPtr)
			Expect(err).NotTo(HaveOccurred())
			tn2, err := EncodeArgsKey("tn", nilStrPtr)
			Expect(err).NotTo(HaveOccurred())
			Expect(tn1).NotTo(Equal(tn2))

			// Struct holding a nil interface field
			type ifaceHolder struct{ V any }
			_, err = EncodeArgsKey("iface", ifaceHolder{V: nil})
			Expect(err).NotTo(HaveOccurred())

			// EncodeArgsKey keeps +0.0 and -0.0 distinct for both float32 and float64
			az32Pos, err := EncodeArgsKey("fz", float32(0))
			Expect(err).NotTo(HaveOccurred())
			az32Neg, err := EncodeArgsKey("fz", float32(math.Copysign(0, -1)))
			Expect(err).NotTo(HaveOccurred())
			Expect(az32Pos).NotTo(Equal(az32Neg))

			az64Pos, err := EncodeArgsKey("fz64", float64(0))
			Expect(err).NotTo(HaveOccurred())
			az64Neg, err := EncodeArgsKey("fz64", math.Copysign(0, -1))
			Expect(err).NotTo(HaveOccurred())
			Expect(az64Pos).NotTo(Equal(az64Neg))

			// Float zero keys inside maps remain distinct in EncodeArgsKey
			mDup := map[any]int{float32(0): 1, float32(math.Copysign(0, -1)): 2}
			_, err = EncodeArgsKey("mapf", mDup)
			Expect(err).NotTo(HaveOccurred())

			// Cyclic pointer, slice, and map return CacheCodecError
			type cycNode struct{ Next *cycNode }
			cn := &cycNode{}
			cn.Next = cn
			_, err = EncodeArgsKey("cycPtr", cn)
			Expect(err).To(HaveOccurred())

			cycSlice := make([]any, 1)
			cycSlice[0] = cycSlice
			_, err = EncodeArgsKey("cycSlice", cycSlice)
			Expect(err).To(HaveOccurred())

			cycMap := make(map[string]any)
			cycMap["self"] = cycMap
			_, err = EncodeArgsKey("cycMap", cycMap)
			Expect(err).To(HaveOccurred())

			// Exponential DAG hits step/byte complexity budget before OOM
			type dagNode struct{ L, R *dagNode }
			leaf := &dagNode{}
			cur := leaf
			for range 20 {
				cur = &dagNode{L: cur, R: cur}
			}
			_, err = EncodeArgsKey("dag", cur)
			Expect(err).To(HaveOccurred())

			// Oversized string and oversized TextMarshaler hit byte budget
			_, err = EncodeArgsKey("hugeStr", strings.Repeat("a", 70*1024))
			Expect(err).To(HaveOccurred())
			_, err = EncodeArgsKey("hugeTM", textKey{val: strings.Repeat("b", 70*1024)})
			Expect(err).To(HaveOccurred())

			// Deterministic map ordering with duplicate encoded keys (tie-breaker on value)
			dupMap := map[sameTextKey]int{{id: 1}: 10, {id: 2}: 20}
			dm1, err := EncodeArgsKey("dupMap", dupMap)
			Expect(err).NotTo(HaveOccurred())
			dm2, err := EncodeArgsKey("dupMap", dupMap)
			Expect(err).NotTo(HaveOccurred())
			Expect(dm1).To(Equal(dm2))
		})
	})
})
