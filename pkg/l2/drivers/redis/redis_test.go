package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"strconv"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestRedisDriver(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Redis L2 Driver Suite")
}

// hookableFakeRedis wraps a real go-redis client with a Hook that intercepts Process & ProcessPipeline in memory.
type inMemoryRedisHook struct {
	data      map[string][]byte
	ttls      map[string]time.Duration
	gens      map[string]int64
	pipeErr   error
	getErr    error
	keyGetErr map[string]error
	setErr    error
	delErr    error
	incrErr   error
	rawGenStr map[string]string
}

func newInMemoryRedisHook() *inMemoryRedisHook {
	return &inMemoryRedisHook{
		data:      make(map[string][]byte),
		ttls:      make(map[string]time.Duration),
		gens:      make(map[string]int64),
		keyGetErr: make(map[string]error),
		rawGenStr: make(map[string]string),
	}
}

func (h *inMemoryRedisHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (h *inMemoryRedisHook) ProcessHook(_ goredis.ProcessHook) goredis.ProcessHook {
	return func(_ context.Context, cmd goredis.Cmder) error {
		return h.execCmd(cmd)
	}
}

func (h *inMemoryRedisHook) ProcessPipelineHook(_ goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(_ context.Context, cmds []goredis.Cmder) error {
		if h.pipeErr != nil {
			for _, c := range cmds {
				c.SetErr(h.pipeErr)
			}
			return h.pipeErr
		}
		var firstErr error
		for _, c := range cmds {
			if err := h.execCmd(c); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		return firstErr
	}
}

func (h *inMemoryRedisHook) execCmd(cmd goredis.Cmder) error {
	switch c := cmd.(type) {
	case *goredis.StringCmd:
		key := c.Args()[1].(string)
		if err, ok := h.keyGetErr[key]; ok {
			c.SetErr(err)
			return err
		}
		if h.getErr != nil {
			c.SetErr(h.getErr)
			return h.getErr
		}
		if raw, ok := h.rawGenStr[key]; ok {
			c.SetVal(raw)
			return nil
		}
		if v, ok := h.data[key]; ok {
			c.SetVal(string(v))
			return nil
		}
		c.SetErr(goredis.Nil)
		return goredis.Nil
	case *goredis.DurationCmd:
		key := c.Args()[1].(string)
		if ttl, ok := h.ttls[key]; ok {
			c.SetVal(ttl)
		} else {
			c.SetVal(-1)
		}
		return nil
	case *goredis.StatusCmd:
		if h.setErr != nil {
			c.SetErr(h.setErr)
			return h.setErr
		}
		key := c.Args()[1].(string)
		val := c.Args()[2]
		switch b := val.(type) {
		case []byte:
			h.data[key] = append([]byte(nil), b...)
		case string:
			h.data[key] = []byte(b)
		}
		if len(c.Args()) >= 5 {
			unit, _ := c.Args()[3].(string)
			if v, ok := c.Args()[4].(int64); ok && v > 0 {
				if unit == "ex" {
					h.ttls[key] = time.Duration(v) * time.Second
				} else {
					h.ttls[key] = time.Duration(v) * time.Millisecond
				}
			}
		}
		c.SetVal("OK")
		return nil
	case *goredis.IntCmd:
		name := c.Name()
		if name == "del" {
			if h.delErr != nil {
				c.SetErr(h.delErr)
				return h.delErr
			}
			for _, a := range c.Args()[1:] {
				k := a.(string)
				delete(h.data, k)
				delete(h.ttls, k)
			}
			c.SetVal(1)
			return nil
		}
		if name == "incr" {
			if h.incrErr != nil {
				c.SetErr(h.incrErr)
				return h.incrErr
			}
			key := c.Args()[1].(string)
			h.gens[key]++
			h.data[key] = []byte(strconv.FormatInt(h.gens[key], 10))
			c.SetVal(h.gens[key])
			return nil
		}
	}
	return nil
}

type closeErrClient struct {
	redisClient
	err error
}

func (c closeErrClient) Close() error { return c.err }

type testRedisOverride struct {
	Component
	called bool
}

func (o *testRedisOverride) RedisConfigOverride(_ string, opts *goredis.UniversalOptions) {
	o.called = true
	opts.PoolSize = 99
}

type testRedisTLS struct {
	Component
}

func (*testRedisTLS) RedisTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

var _ = Describe("Redis L2Store Driver", func() {
	It("performs pipelined Get/GetMany with PTTL, Set/SetMany, Delete, Generation, Close, and error handling", func() {
		ctx := context.Background()
		hook := newInMemoryRedisHook()
		raw := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:0"})
		raw.AddHook(hook)

		store := NewStoreWithClient("", raw)
		Expect(store.Name()).To(Equal("redis:primary"))

		// Miss
		opt, err := store.Get(ctx, "missing")
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsEmpty()).To(BeTrue())

		// Set & Get with TTL
		Expect(store.Set(ctx, "k1", []byte("val1"), 5*time.Second)).NotTo(HaveOccurred())
		opt, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("val1")))
		Expect(entry.HasTTL).To(BeTrue())
		Expect(entry.TTL).To(Equal(5 * time.Second))

		// SetMany & GetMany
		Expect(store.SetMany(ctx, nil, 0)).NotTo(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k2": []byte("v2"), "k3": []byte("v3")}, 2*time.Second)).NotTo(HaveOccurred())
		many, err := store.GetMany(ctx, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(BeEmpty())
		many, err = store.GetMany(ctx, []string{"k1", "k2", "missing"})
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(HaveLen(2))
		Expect(many["k2"].HasTTL).To(BeTrue())

		// PTTL -2 (expired between GET and PTTL) and 0 (<1ms left) are treated as misses in Get and GetMany
		hook.data["expiring"] = []byte("v")
		hook.ttls["expiring"] = -2
		optExp, err := store.Get(ctx, "expiring")
		Expect(err).NotTo(HaveOccurred())
		Expect(optExp.IsEmpty()).To(BeTrue())

		hook.data["zero-ttl"] = []byte("v")
		hook.ttls["zero-ttl"] = 0
		manyExp, err := store.GetMany(ctx, []string{"expiring", "zero-ttl", "k2"})
		Expect(err).NotTo(HaveOccurred())
		Expect(manyExp).To(HaveLen(1))
		Expect(manyExp).To(HaveKey("k2"))
		delete(hook.data, "expiring")
		delete(hook.ttls, "expiring")
		delete(hook.data, "zero-ttl")
		delete(hook.ttls, "zero-ttl")

		// Delete (single key and multi-key cluster-safe pipelined DEL)
		Expect(store.Delete(ctx)).NotTo(HaveOccurred())
		Expect(store.Delete(ctx, "k1")).NotTo(HaveOccurred())
		opt, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsEmpty()).To(BeTrue())
		Expect(store.Delete(ctx, "k2", "k3")).NotTo(HaveOccurred())
		Expect(store.Set(ctx, "k2", []byte("v2"), 0)).NotTo(HaveOccurred())

		// Generation
		gen, err := store.GetGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(0)))

		gen, err = store.BumpGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		gen, err = store.GetGeneration(ctx, "gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		// Invalid generation string
		hook.rawGenStr["badgen"] = "not-a-number"
		_, err = store.GetGeneration(ctx, "badgen")
		Expect(err).To(HaveOccurred())

		// Error paths
		boom := errors.New("redis failure")
		hook.pipeErr = boom
		_, err = store.Get(ctx, "k2")
		Expect(err).To(HaveOccurred())
		_, err = store.GetMany(ctx, []string{"k2"})
		Expect(err).To(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k2": []byte("x")}, 0)).To(HaveOccurred())
		hook.pipeErr = nil

		// Per-command error inside pipeline when Exec returns nil? Test getErr directly
		hook.getErr = boom
		_, err = store.Get(ctx, "k2")
		Expect(err).To(HaveOccurred())
		_, err = store.GetMany(ctx, []string{"k2"})
		Expect(err).To(HaveOccurred())
		_, err = store.GetGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		hook.getErr = nil

		hook.setErr = boom
		Expect(store.Set(ctx, "k2", []byte("x"), 0)).To(HaveOccurred())
		hook.setErr = nil

		// GetMany where earlier key is Nil and later key returns a real Redis error (e.g. WRONGTYPE)
		hook.keyGetErr["wrongtype"] = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
		_, err = store.GetMany(ctx, []string{"missing", "wrongtype"})
		Expect(err).To(HaveOccurred())
		delete(hook.keyGetErr, "wrongtype")

		hook.delErr = boom
		Expect(store.Delete(ctx, "k2")).To(HaveOccurred())
		Expect(store.Delete(ctx, "k2", "k3")).To(HaveOccurred())
		hook.delErr = nil

		hook.incrErr = boom
		_, err = store.BumpGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		hook.incrErr = nil

		// Close error and success
		errStore := &Store{name: "redis:err", client: closeErrClient{redisClient: raw, err: boom}}
		Expect(errStore.Close()).To(HaveOccurred())
		Expect(store.Close()).NotTo(HaveOccurred())

		// NewStore with nil options
		sDefault := NewStore("", nil)
		Expect(sDefault.Name()).To(Equal("redis:primary"))
		Expect(sDefault.Close()).NotTo(HaveOccurred())
	})

	It("wires RedisAutoConfig, YAML config, TLS provider, and config override in Rays container", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"redis": map[string]any{
				"primary": map[string]any{
					"host": "127.0.0.1",
					"port": 6379,
				},
				"secondary": map[string]any{
					"addrs": []string{"127.0.0.1:6380"},
				},
			},
		}, "rays.cache.l2")).NotTo(HaveOccurred())

		override := &testRedisOverride{}
		AddBeamFor(override)
		AddBeamFor(&testRedisTLS{})
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		engine := GetBeamDefaultInstance[L2StoreEngine]()
		Expect(engine).NotTo(BeNil())

		s1, err := engine.Store("")
		Expect(err).NotTo(HaveOccurred())
		Expect(s1.Name()).To(Equal("redis:primary"))
		Expect(override.called).To(BeTrue())
		Expect(s1.Close()).NotTo(HaveOccurred())

		s2, err := engine.Store("secondary")
		Expect(err).NotTo(HaveOccurred())
		Expect(s2.Name()).To(Equal("redis:secondary"))
		Expect(s2.Close()).NotTo(HaveOccurred())

		s3, err := engine.Store("fallback")
		Expect(err).NotTo(HaveOccurred())
		Expect(s3.Close()).NotTo(HaveOccurred())

		// Empty props fallback
		emptyProps := &RedisConfigurationProperties{}
		Expect(emptyProps.optionsFor("missing").Addrs).To(Equal([]string{"127.0.0.1:6379"}))
	})
})
