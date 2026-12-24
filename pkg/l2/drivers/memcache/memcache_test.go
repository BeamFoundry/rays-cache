package memcache

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	mc "github.com/bradfitz/gomemcache/memcache"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestMemcacheDriver(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Memcache L2 Driver Suite")
}

type fakeMemcacheClient struct {
	items        map[string]*mc.Item
	getErr       error
	getMultiErr  error
	setErr       error
	addErr       error
	delErr       error
	incErr       error
	closeErr     error
	incAfterRace uint64
	raceNotStore bool
	closed       bool
}

func newFakeMemcacheClient() *fakeMemcacheClient {
	return &fakeMemcacheClient{items: make(map[string]*mc.Item)}
}

func (f *fakeMemcacheClient) Get(key string) (*mc.Item, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	item, ok := f.items[key]
	if !ok {
		return nil, mc.ErrCacheMiss
	}
	return item, nil
}

func (f *fakeMemcacheClient) GetMulti(keys []string) (map[string]*mc.Item, error) {
	if f.getMultiErr != nil {
		return nil, f.getMultiErr
	}
	out := make(map[string]*mc.Item, len(keys))
	for _, k := range keys {
		if item, ok := f.items[k]; ok {
			out[k] = item
		}
	}
	return out, nil
}

func (f *fakeMemcacheClient) Set(item *mc.Item) error {
	if f.setErr != nil {
		return f.setErr
	}
	f.items[item.Key] = &mc.Item{Key: item.Key, Value: append([]byte(nil), item.Value...), Expiration: item.Expiration}
	return nil
}

func (f *fakeMemcacheClient) Add(item *mc.Item) error {
	if f.raceNotStore {
		f.raceNotStore = false
		f.items[item.Key] = &mc.Item{Key: item.Key, Value: []byte("1")}
		return mc.ErrNotStored
	}
	if f.addErr != nil {
		return f.addErr
	}
	if _, exists := f.items[item.Key]; exists {
		return mc.ErrNotStored
	}
	f.items[item.Key] = &mc.Item{Key: item.Key, Value: append([]byte(nil), item.Value...)}
	return nil
}

func (f *fakeMemcacheClient) Delete(key string) error {
	if f.delErr != nil {
		return f.delErr
	}
	if _, ok := f.items[key]; !ok {
		return mc.ErrCacheMiss
	}
	delete(f.items, key)
	return nil
}

func (f *fakeMemcacheClient) Increment(key string, delta uint64) (uint64, error) {
	if f.incErr != nil {
		return 0, f.incErr
	}
	item, ok := f.items[key]
	if !ok {
		return 0, mc.ErrCacheMiss
	}
	cur, err := strconv.ParseUint(string(item.Value), 10, 64)
	if err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err)
	}
	cur += delta + f.incAfterRace
	item.Value = []byte(strconv.FormatUint(cur, 10))
	return cur, nil
}

func (f *fakeMemcacheClient) Close() error {
	f.closed = true
	return f.closeErr
}

type retryGetErrClient struct {
	*fakeMemcacheClient
	calls int
}

func (r *retryGetErrClient) Get(_ string) (*mc.Item, error) {
	r.calls++
	if r.calls == 1 {
		return nil, mc.ErrCacheMiss
	}
	return nil, errors.New("retry get boom")
}

type retryIncErrClient struct {
	*fakeMemcacheClient
	calls int
}

func (r *retryIncErrClient) Increment(_ string, _ uint64) (uint64, error) {
	r.calls++
	if r.calls == 1 {
		return 0, mc.ErrCacheMiss
	}
	return 0, errors.New("retry increment boom")
}

type testMemcacheOverride struct {
	Component
	called bool
}

func (o *testMemcacheOverride) MemcacheConfigOverride(_ string, client *mc.Client) {
	o.called = true
	client.MaxIdleConns = 12
}

var _ = Describe("Memcache L2Store Driver", func() {
	It("handles Get/GetMany, Set/SetMany, Delete, Generation (including Add race), Close, and error paths", func() {
		ctx := context.Background()
		fake := newFakeMemcacheClient()
		store := &Store{name: "memcache:primary", client: fake}
		Expect(store.Name()).To(Equal("memcache:primary"))

		// Miss
		opt, err := store.Get(ctx, "missing")
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsEmpty()).To(BeTrue())

		// Set & Get
		Expect(store.Set(ctx, "k1", []byte("v1"), 5*time.Second)).NotTo(HaveOccurred())
		opt, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("v1")))

		// SetMany & GetMany
		Expect(store.SetMany(ctx, map[string][]byte{"k2": []byte("v2")}, 0)).NotTo(HaveOccurred())
		many, err := store.GetMany(ctx, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(BeEmpty())
		many, err = store.GetMany(ctx, []string{"k1", "k2", "missing"})
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(HaveLen(2))

		// Delete (present and missing)
		Expect(store.Delete(ctx, "k1", "missing")).NotTo(HaveOccurred())

		// Generation: absent initializes a fresh non-zero seed; Bump increments it; eviction produces a brand new seed
		gen1, err := store.GetGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen1).To(BeNumerically(">", uint64(0)))

		gen2, err := store.BumpGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen2).To(Equal(gen1 + 1))

		genRead, err := store.GetGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(genRead).To(Equal(gen2))

		// Simulated LRU eviction of generation key -> fresh random non-reused seed (never 0 or previous gen)
		delete(fake.items, encodeMemcacheKey("gen"))
		genEvicted, err := store.GetGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(genEvicted).To(BeNumerically(">", uint64(0)))
		Expect(genEvicted).NotTo(Equal(gen2))

		// BumpGeneration on absent key initializes a fresh seed via Add
		genFreshBump, err := store.BumpGeneration(ctx, "freshbump")
		Expect(err).NotTo(HaveOccurred())
		Expect(genFreshBump).To(BeNumerically(">", uint64(0)))

		// GetGeneration concurrent Add race (ErrNotStored -> retry Get)
		fake.raceNotStore = true
		genRacedGet, err := store.GetGeneration(ctx, "raceget")
		Expect(err).NotTo(HaveOccurred())
		Expect(genRacedGet).To(Equal(uint64(1)))

		// GetGeneration retry Get error after Add returns ErrNotStored
		fakeGetRace := &fakeMemcacheClient{items: map[string]*mc.Item{}, raceNotStore: true}
		storeGetRace := &Store{name: "memcache:getrace", client: &retryGetErrClient{fakeMemcacheClient: fakeGetRace}}
		_, err = storeGetRace.GetGeneration(ctx, "rget")
		Expect(err).To(HaveOccurred())

		// GetGeneration Add non-ErrNotStored error
		fake.addErr = errors.New("add boom")
		_, err = store.GetGeneration(ctx, "getaddfail")
		Expect(err).To(HaveOccurred())
		fake.addErr = nil

		// BumpGeneration concurrent Add race (ErrNotStored -> retry Increment)
		fake.raceNotStore = true
		gen, err := store.BumpGeneration(ctx, "racegen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(2)))

		// Key sanitization: whitespace, control chars, >250 bytes, empty, and hash prefix all work consistently
		for _, specialKey := range []string{"key with spaces", "ctrl\nkey", strings.Repeat("k", 300), "", memcacheHashPrefix + "pre"} {
			Expect(store.Set(ctx, specialKey, []byte("ok"), time.Minute)).NotTo(HaveOccurred())
			got, gErr := store.Get(ctx, specialKey)
			Expect(gErr).NotTo(HaveOccurred())
			Expect(got.IsPresent()).To(BeTrue())
			mGot, mErr := store.GetMany(ctx, []string{specialKey})
			Expect(mErr).NotTo(HaveOccurred())
			Expect(mGot).To(HaveKey(specialKey))
			Expect(store.Delete(ctx, specialKey)).NotTo(HaveOccurred())
		}

		// BumpGeneration Add non-ErrNotStored error
		fake.addErr = errors.New("add boom")
		_, err = store.BumpGeneration(ctx, "addfail")
		Expect(err).To(HaveOccurred())
		fake.addErr = nil

		// Invalid generation value
		fake.items["badgen"] = &mc.Item{Key: "badgen", Value: []byte("xyz")}
		_, err = store.GetGeneration(ctx, "badgen")
		Expect(err).To(HaveOccurred())

		// Retry Increment failure after Add returns ErrNotStored
		fakeRace := &fakeMemcacheClient{
			items:        map[string]*mc.Item{},
			raceNotStore: true,
		}
		fakeRace.items["r2"] = &mc.Item{Key: "r2", Value: []byte("notnum")}
		// First Increment sees ErrCacheMiss? Use a custom wrapper to return ErrCacheMiss on 1st call, error on 2nd
		retryErrClient := &retryIncErrClient{fakeMemcacheClient: fakeRace}
		storeRace := &Store{name: "memcache:race", client: retryErrClient}
		_, err = storeRace.BumpGeneration(ctx, "r3")
		Expect(err).To(HaveOccurred())

		// Context cancellation checks
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = store.Get(canceled, "k2")
		Expect(err).To(HaveOccurred())
		_, err = store.GetMany(canceled, []string{"k2"})
		Expect(err).To(HaveOccurred())
		Expect(store.Set(canceled, "k2", []byte("x"), 0)).To(HaveOccurred())
		Expect(store.SetMany(canceled, map[string][]byte{"k2": []byte("x")}, 0)).To(HaveOccurred())
		Expect(store.Delete(canceled, "k2")).To(HaveOccurred())
		_, err = store.GetGeneration(canceled, "gen")
		Expect(err).To(HaveOccurred())
		_, err = store.BumpGeneration(canceled, "gen")
		Expect(err).To(HaveOccurred())

		// Client error paths
		boom := errors.New("mc down")
		fake.getErr = boom
		_, err = store.Get(ctx, "k2")
		Expect(err).To(HaveOccurred())
		_, err = store.GetGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		fake.getErr = nil

		fake.getMultiErr = boom
		_, err = store.GetMany(ctx, []string{"k2"})
		Expect(err).To(HaveOccurred())
		fake.getMultiErr = nil

		fake.setErr = boom
		Expect(store.Set(ctx, "k2", []byte("x"), 0)).To(HaveOccurred())
		fake.setErr = nil

		fake.delErr = boom
		Expect(store.Delete(ctx, "k2")).To(HaveOccurred())
		fake.delErr = nil

		fake.incErr = boom
		_, err = store.BumpGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		fake.incErr = nil

		fake.closeErr = boom
		Expect(store.Close()).To(HaveOccurred())
		fake.closeErr = nil
		Expect(store.Close()).NotTo(HaveOccurred())

		// Expiration helper boundary: <=30d relative, >30d absolute Unix timestamp, and MaxInt32 cap
		fixedNow := time.Unix(1_700_000_000, 0)
		Expect(ttlToMemcacheExpiration(0, fixedNow)).To(Equal(int32(0)))
		Expect(ttlToMemcacheExpiration(1500*time.Millisecond, fixedNow)).To(Equal(int32(2)))
		Expect(ttlToMemcacheExpiration(30*24*time.Hour, fixedNow)).To(Equal(int32(maxRelativeExpirationSec)))
		Expect(ttlToMemcacheExpiration(31*24*time.Hour, fixedNow)).To(Equal(int32(fixedNow.Unix() + 31*24*3600)))
		Expect(ttlToMemcacheExpiration(time.Duration(math.MaxInt64), fixedNow)).To(Equal(int32(math.MaxInt32)))

		// Explicit nowFunc branch coverage
		storeWithClock := &Store{name: "memcache:clk", client: fake, nowFunc: func() time.Time { return fixedNow }}
		Expect(storeWithClock.Set(ctx, "longttl", []byte("v"), 31*24*time.Hour)).NotTo(HaveOccurred())
		Expect(fake.items["longttl"].Expiration).To(Equal(int32(fixedNow.Unix() + 31*24*3600)))

		// Constructors
		s1 := NewStore("", time.Second, 5)
		Expect(s1.Name()).To(Equal("memcache:primary"))
		Expect(s1.Close()).NotTo(HaveOccurred())

		s2 := NewStoreWithClient("", mc.New("127.0.0.1:11211"))
		Expect(s2.Name()).To(Equal("memcache:primary"))
		Expect(s2.Close()).NotTo(HaveOccurred())
	})

	It("wires MemcacheAutoConfig, YAML config, and config override in Rays container", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"memcache": map[string]any{
				"primary": map[string]any{
					"host":         "127.0.0.1",
					"port":         11211,
					"timeout":      "1s",
					"maxIdleConns": 4,
				},
				"secondary": map[string]any{
					"servers": []string{"127.0.0.1:11212"},
				},
			},
		}, "rays.cache.l2")).NotTo(HaveOccurred())

		override := &testMemcacheOverride{}
		AddBeamFor(override)
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		engine := GetBeamDefaultInstance[L2StoreEngine]()
		Expect(engine).NotTo(BeNil())

		s1, err := engine.Store("")
		Expect(err).NotTo(HaveOccurred())
		Expect(s1.Name()).To(Equal("memcache:primary"))
		Expect(override.called).To(BeTrue())
		Expect(s1.Close()).NotTo(HaveOccurred())

		s2, err := engine.Store("secondary")
		Expect(err).NotTo(HaveOccurred())
		Expect(s2.Name()).To(Equal("memcache:secondary"))
		Expect(s2.Close()).NotTo(HaveOccurred())

		s3, err := engine.Store("fallback")
		Expect(err).NotTo(HaveOccurred())
		Expect(s3.Close()).NotTo(HaveOccurred())

		emptyProps := &MemcacheConfigurationProperties{}
		Expect(emptyProps.configFor("missing").serverList()).To(Equal([]string{"127.0.0.1:11211"}))
		Expect((memcacheInstanceConfig{servers: []string{"127.0.0.1:11212"}}).serverList()).To(Equal([]string{"127.0.0.1:11212"}))
	})
})
