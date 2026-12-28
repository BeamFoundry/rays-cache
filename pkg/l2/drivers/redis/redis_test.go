package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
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
	pubErr    error
	rawGenStr map[string]string
	pubChans  map[string][]chan *goredis.Message
	pubMu     sync.Mutex
}

func newInMemoryRedisHook() *inMemoryRedisHook {
	return &inMemoryRedisHook{
		data:      make(map[string][]byte),
		ttls:      make(map[string]time.Duration),
		gens:      make(map[string]int64),
		keyGetErr: make(map[string]error),
		rawGenStr: make(map[string]string),
		pubChans:  make(map[string][]chan *goredis.Message),
	}
}

func (h *inMemoryRedisHook) registerSub(channel string, ch chan *goredis.Message) {
	h.pubMu.Lock()
	h.pubChans[channel] = append(h.pubChans[channel], ch)
	h.pubMu.Unlock()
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
		if name == "publish" {
			if h.pubErr != nil {
				c.SetErr(h.pubErr)
				return h.pubErr
			}
			channel := c.Args()[1].(string)
			var payload string
			switch v := c.Args()[2].(type) {
			case []byte:
				payload = string(v)
			case string:
				payload = v
			}
			h.pubMu.Lock()
			chans := append([]chan *goredis.Message(nil), h.pubChans[channel]...)
			h.pubMu.Unlock()
			for _, ch := range chans {
				ch <- &goredis.Message{Channel: channel, Payload: payload}
			}
			c.SetVal(int64(len(chans)))
			return nil
		}
	}
	return nil
}

type fakeRedisSubConn struct {
	ch         chan *goredis.Message
	onReceive  func(ctx context.Context) error
	receiveErr error
	closeErr   error
	closeOnce  sync.Once
}

func (f *fakeRedisSubConn) Receive(ctx context.Context) (any, error) {
	if f.onReceive != nil {
		if err := f.onReceive(ctx); err != nil {
			return nil, err
		}
	}
	if f.receiveErr != nil {
		return nil, f.receiveErr
	}
	return &goredis.Subscription{Kind: "subscribe"}, nil
}

func (f *fakeRedisSubConn) Channel(_ ...goredis.ChannelOption) <-chan *goredis.Message {
	return f.ch
}

func (f *fakeRedisSubConn) closeCh() {
	f.closeOnce.Do(func() {
		if f.ch != nil {
			close(f.ch)
		}
	})
}

func (f *fakeRedisSubConn) Close() error {
	f.closeCh()
	return f.closeErr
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

	It("exposes native Redis PUBLISH/SUBSCRIBE via NativePubSubProvider and handles all edge cases", func() {
		ctx := context.Background()
		hook := newInMemoryRedisHook()
		raw := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
		raw.AddHook(hook)

		store := NewStoreWithClient("pubsub", raw)
		ps := store.PubSub()
		Expect(ps).NotTo(BeNil())

		// Default openSubscription path hits real client.Subscribe (fails cleanly on unreachable port 1)
		shortCtx, cancelShort := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancelShort()
		_, err := ps.Subscribe(shortCtx, "unreachable:topic", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))

		// Wire in-memory subscription factory for deterministic unit testing
		rps := ps.(*redisPubSub)
		var nextConn *fakeRedisSubConn
		rps.subscribeFn = func(_ context.Context, channel string) redisSubscriptionConn {
			if nextConn != nil {
				c := nextConn
				nextConn = nil
				return c
			}
			ch := make(chan *goredis.Message, 8)
			hook.registerSub(channel, ch)
			return &fakeRedisSubConn{ch: ch}
		}

		// Validation errors on Publish, PublishBatch, Subscribe
		Expect(ps.Publish(ctx, " ", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
		Expect(ps.Publish(ctx, "t", nil)).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, " ", nil)).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "t", nil)).NotTo(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{nil})).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, " ", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", nil)
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil }, messaging.WithBroadcast(), messaging.WithConsumerGroup("g1"))
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil }, messaging.WithConsumerGroup("g1"))
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingConfigErrorName))

		// Subscribe, Publish (including nil ctx), PublishBatch (including nil ctx), and deliver messages
		got := make(chan string, 4)
		//nolint:staticcheck // Intentionally testing nil-context normalization
		sub, err := ps.Subscribe(nil, "rays:inv", func(_ context.Context, m *messaging.Message) Error {
			got <- string(m.Payload)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(sub.Topic()).To(Equal("rays:inv"))

		//nolint:staticcheck // Intentionally testing nil-context normalization
		Expect(ps.Publish(nil, "rays:inv", messaging.NewMessage("", []byte("ev1")))).NotTo(HaveOccurred())
		//nolint:staticcheck // Intentionally testing nil-context normalization
		Expect(ps.PublishBatch(nil, "rays:inv", []*messaging.Message{
			messaging.NewMessage("", []byte("ev2")),
			messaging.NewMessage("", []byte("ev3")),
		})).NotTo(HaveOccurred())

		Eventually(got, time.Second).Should(Receive(Equal("ev1")))
		Eventually(got, time.Second).Should(Receive(Equal("ev2")))
		Eventually(got, time.Second).Should(Receive(Equal("ev3")))

		// Publish & PublishBatch error propagation
		hook.pubErr = errors.New("pub down")
		Expect(ps.Publish(ctx, "rays:inv", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "rays:inv", []*messaging.Message{messaging.NewMessage("", []byte("x"))})).To(HaveOccurred())
		hook.pubErr = nil

		// Natural channel close exits reader goroutine cleanly (wait for goroutine exit before Close so !ok branch is deterministic)
		extConn := &fakeRedisSubConn{ch: make(chan *goredis.Message, 1)}
		nextConn = extConn
		subExt, err := ps.Subscribe(ctx, "ext-close", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())
		extConn.closeCh()
		Eventually(subExt.(*redisSubscription).done, time.Second).Should(BeClosed())
		nextConn = nil
		Expect(subExt.Close()).NotTo(HaveOccurred())

		// Bounded SUBSCRIBE ack timeout when caller passes context.Background() without deadline
		prevTimeout := rps.subscribeTimeout
		rps.subscribeTimeout = 30 * time.Millisecond
		nextConn = &fakeRedisSubConn{
			ch: make(chan *goredis.Message),
			onReceive: func(rctx context.Context) error {
				<-rctx.Done()
				return rctx.Err()
			},
		}
		_, err = ps.Subscribe(context.Background(), "stalled-ack", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))
		rps.subscribeTimeout = prevTimeout

		// Closing a subscription from inside its own delivery handler must NOT deadlock!
		handlerDone := make(chan struct{})
		var selfSub messaging.Subscription
		selfCh := make(chan *goredis.Message, 2)
		nextConn = &fakeRedisSubConn{ch: selfCh}
		selfSub, err = ps.Subscribe(ctx, "self-close", func(_ context.Context, _ *messaging.Message) Error {
			Expect(selfSub.Close()).NotTo(HaveOccurred())
			close(handlerDone)
			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		selfCh <- &goredis.Message{Channel: "self-close", Payload: "trigger"}
		Eventually(handlerDone, time.Second).Should(BeClosed())
		Eventually(selfSub.(*redisSubscription).done, time.Second).Should(BeClosed())

		// Subscription close error propagation via PubSub.Close
		closeErrConn := &fakeRedisSubConn{ch: make(chan *goredis.Message), closeErr: errors.New("conn close fail")}
		nextConn = closeErrConn
		_, err = ps.Subscribe(ctx, "err-close", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())

		Expect(sub.Close()).NotTo(HaveOccurred())
		Expect(sub.Close()).NotTo(HaveOccurred())

		// Close propagates closeErr from remaining active subscription and is idempotent
		Expect(ps.Close()).To(HaveOccurred())
		Expect(ps.Close()).NotTo(HaveOccurred())

		// Operations on closed pubsub return MessagingClosedError
		Expect(ps.Publish(ctx, "t", messaging.NewMessage("", []byte("x"))).Name()).To(Equal(messaging.MessagingClosedErrorName))
		Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{messaging.NewMessage("", []byte("x"))}).Name()).To(Equal(messaging.MessagingClosedErrorName))
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingClosedErrorName))

		// Concurrent Close during conn.Receive closes conn and returns MessagingClosedError
		raw2 := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
		store2 := NewStoreWithClient("conc", raw2)
		ps2 := store2.PubSub().(*redisPubSub)
		ps2.subscribeFn = func(_ context.Context, _ string) redisSubscriptionConn {
			return &fakeRedisSubConn{
				ch: make(chan *goredis.Message),
				onReceive: func(_ context.Context) error {
					Expect(ps2.Close()).NotTo(HaveOccurred())
					return nil
				},
			}
		}
		_, err = ps2.Subscribe(ctx, "conc", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingClosedErrorName))

		Expect(store.Close()).NotTo(HaveOccurred())
		Expect(store2.Close()).NotTo(HaveOccurred())
	})
})
