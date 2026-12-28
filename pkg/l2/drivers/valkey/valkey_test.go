package valkey

import (
	"context"
	"crypto/tls"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vk "github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/mock"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestValkeyDriver(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Valkey L2 Driver Suite")
}

type fakeValkeyClient struct {
	vk.Client
	getErr        error
	setErr        error
	delErr        error
	incrErr       error
	pubErr        error
	subErr        error
	subErrFn      func() error
	onSubscribe   func()
	poolSlots     chan struct{}
	data          map[string][]byte
	ttls          map[string]int64
	gens          map[string]int64
	rawGen        map[string]string
	subs          map[string][]*fakeDedicatedValkeyClient
	subMu         sync.Mutex
	dedicateCalls atomic.Int32
	releasedPool  atomic.Int32
	closed        bool
}

func newFakeValkeyClient() *fakeValkeyClient {
	return &fakeValkeyClient{
		data:   make(map[string][]byte),
		ttls:   make(map[string]int64),
		gens:   make(map[string]int64),
		rawGen: make(map[string]string),
		subs:   make(map[string][]*fakeDedicatedValkeyClient),
	}
}

func (f *fakeValkeyClient) Dedicate() (client vk.DedicatedClient, cancel func()) {
	f.dedicateCalls.Add(1)
	if f.poolSlots != nil {
		f.poolSlots <- struct{}{}
	}
	dc := &fakeDedicatedValkeyClient{parent: f}
	var releaseOnce sync.Once
	return dc, func() {
		releaseOnce.Do(func() {
			if f.poolSlots != nil {
				<-f.poolSlots
				f.releasedPool.Add(1)
			}
		})
	}
}

func (f *fakeValkeyClient) subCount(ch string) int {
	f.subMu.Lock()
	defer f.subMu.Unlock()
	return len(f.subs[ch])
}

func (f *fakeValkeyClient) dropChannel(ch string, dropErr error) {
	f.subMu.Lock()
	targets := append([]*fakeDedicatedValkeyClient(nil), f.subs[ch]...)
	delete(f.subs, ch)
	f.subMu.Unlock()
	for _, dc := range targets {
		dc.mu.Lock()
		if dc.hookDone != nil {
			if dropErr != nil {
				dc.hookDone <- dropErr
			}
			close(dc.hookDone)
			dc.hookDone = nil
		}
		dc.mu.Unlock()
	}
}

type fakeDedicatedValkeyClient struct {
	vk.DedicatedClient
	parent   *fakeValkeyClient
	hooks    vk.PubSubHooks
	hookDone chan error
	mu       sync.Mutex
}

func (d *fakeDedicatedValkeyClient) B() vk.Builder {
	return mock.NewClient(nil).B()
}

func (d *fakeDedicatedValkeyClient) SetPubSubHooks(hooks vk.PubSubHooks) <-chan error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.hookDone != nil {
		close(d.hookDone)
		d.hookDone = nil
	}
	d.hooks = hooks
	if hooks.OnMessage == nil && hooks.OnSubscription == nil {
		return nil
	}
	ch := make(chan error, 1)
	d.hookDone = ch
	return ch
}

func (d *fakeDedicatedValkeyClient) Do(_ context.Context, cmd vk.Completed) vk.ValkeyResult {
	args := cmd.Commands()
	switch args[0] {
	case "SUBSCRIBE":
		if d.parent.onSubscribe != nil {
			d.parent.onSubscribe()
		}
		if d.parent.subErrFn != nil {
			if err := d.parent.subErrFn(); err != nil {
				return mock.ErrorResult(err)
			}
		}
		if d.parent.subErr != nil {
			return mock.ErrorResult(d.parent.subErr)
		}
		ch := args[1]
		d.parent.subMu.Lock()
		d.parent.subs[ch] = append(d.parent.subs[ch], d)
		d.parent.subMu.Unlock()
		return mock.Result(mock.ValkeyString("OK"))
	case "UNSUBSCRIBE":
		ch := args[1]
		d.parent.subMu.Lock()
		list := d.parent.subs[ch]
		filtered := list[:0]
		for _, item := range list {
			if item != d {
				filtered = append(filtered, item)
			}
		}
		d.parent.subs[ch] = filtered
		d.parent.subMu.Unlock()
		return mock.Result(mock.ValkeyString("OK"))
	default:
		return mock.Result(mock.ValkeyString("OK"))
	}
}

func (f *fakeValkeyClient) B() vk.Builder {
	return mock.NewClient(nil).B()
}

func (f *fakeValkeyClient) Do(_ context.Context, cmd vk.Completed) vk.ValkeyResult {
	return f.exec(cmd)
}

func (f *fakeValkeyClient) DoMulti(_ context.Context, multi ...vk.Completed) []vk.ValkeyResult {
	out := make([]vk.ValkeyResult, len(multi))
	for i, cmd := range multi {
		out[i] = f.exec(cmd)
	}
	return out
}

func (f *fakeValkeyClient) Close() {
	f.closed = true
}

func (f *fakeValkeyClient) exec(cmd vk.Completed) vk.ValkeyResult {
	args := cmd.Commands()
	switch args[0] {
	case "GET":
		if f.getErr != nil {
			return mock.ErrorResult(f.getErr)
		}
		key := args[1]
		if raw, ok := f.rawGen[key]; ok {
			return mock.Result(mock.ValkeyString(raw))
		}
		if v, ok := f.data[key]; ok {
			return mock.Result(mock.ValkeyBlobString(string(v)))
		}
		return mock.Result(mock.ValkeyNil())
	case "PTTL":
		key := args[1]
		if ttl, ok := f.ttls[key]; ok {
			return mock.Result(mock.ValkeyInt64(ttl))
		}
		return mock.Result(mock.ValkeyInt64(-1))
	case "SET":
		if f.setErr != nil {
			return mock.ErrorResult(f.setErr)
		}
		key := args[1]
		f.data[key] = []byte(args[2])
		if len(args) >= 5 && args[3] == "PX" {
			if ms, err := strconv.ParseInt(args[4], 10, 64); err == nil {
				f.ttls[key] = ms
			}
		} else {
			delete(f.ttls, key)
		}
		return mock.Result(mock.ValkeyString("OK"))
	case "DEL":
		if f.delErr != nil {
			return mock.ErrorResult(f.delErr)
		}
		for _, k := range args[1:] {
			delete(f.data, k)
			delete(f.ttls, k)
		}
		return mock.Result(mock.ValkeyInt64(1))
	case "INCR":
		if f.incrErr != nil {
			return mock.ErrorResult(f.incrErr)
		}
		key := args[1]
		f.gens[key]++
		f.data[key] = []byte(strconv.FormatInt(f.gens[key], 10))
		return mock.Result(mock.ValkeyInt64(f.gens[key]))
	case "PUBLISH":
		if f.pubErr != nil {
			return mock.ErrorResult(f.pubErr)
		}
		ch := args[1]
		msg := args[2]
		f.subMu.Lock()
		targets := append([]*fakeDedicatedValkeyClient(nil), f.subs[ch]...)
		f.subMu.Unlock()
		for _, dc := range targets {
			dc.mu.Lock()
			fn := dc.hooks.OnMessage
			dc.mu.Unlock()
			if fn != nil {
				fn(vk.PubSubMessage{Channel: ch, Message: msg})
			}
		}
		return mock.Result(mock.ValkeyInt64(int64(len(targets))))
	default:
		return mock.Result(mock.ValkeyString("OK"))
	}
}

type testValkeyOverride struct {
	Component
	called bool
}

func (o *testValkeyOverride) ValkeyConfigOverride(_ string, opts *vk.ClientOption) {
	o.called = true
	opts.ClientName = "overridden"
}

type testValkeyTLS struct {
	Component
}

func (*testValkeyTLS) ValkeyTLSConfig(_ string) *tls.Config {
	return &tls.Config{MinVersion: tls.VersionTLS13}
}

var _ = Describe("Valkey L2Store Driver", func() {
	It("performs DoMulti Get/GetMany with PTTL, Set/SetMany, Delete, Generation, Close, and error handling", func() {
		ctx := context.Background()
		fake := newFakeValkeyClient()
		store := NewStoreWithClient("", fake)
		Expect(store.Name()).To(Equal("valkey:primary"))

		// Miss
		opt, err := store.Get(ctx, "missing")
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsEmpty()).To(BeTrue())

		// Set with & without TTL, plus sub-millisecond positive TTL normalized to 1ms
		Expect(store.Set(ctx, "k1", []byte("v1"), 4*time.Second)).NotTo(HaveOccurred())
		Expect(store.Set(ctx, "k2", []byte("v2"), 0)).NotTo(HaveOccurred())
		Expect(store.Set(ctx, "subms", []byte("vs"), 500*time.Microsecond)).NotTo(HaveOccurred())
		Expect(fake.ttls["subms"]).To(Equal(int64(1)))
		Expect(store.SetMany(ctx, map[string][]byte{"subms2": []byte("vs2")}, 200*time.Microsecond)).NotTo(HaveOccurred())
		Expect(fake.ttls["subms2"]).To(Equal(int64(1)))

		opt, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("v1")))
		Expect(entry.HasTTL).To(BeTrue())
		Expect(entry.TTL).To(Equal(4 * time.Second))

		// SetMany & GetMany
		Expect(store.SetMany(ctx, nil, 0)).NotTo(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k3": []byte("v3")}, 2*time.Second)).NotTo(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k4": []byte("v4")}, 0)).NotTo(HaveOccurred())

		many, err := store.GetMany(ctx, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(BeEmpty())

		many, err = store.GetMany(ctx, []string{"k1", "k3", "missing"})
		Expect(err).NotTo(HaveOccurred())
		Expect(many).To(HaveLen(2))
		Expect(many["k3"].HasTTL).To(BeTrue())

		// PTTL -2 (expired between GET and PTTL) and 0 (<1ms left) are treated as misses in Get and GetMany
		fake.data["expiring"] = []byte("v")
		fake.ttls["expiring"] = -2
		optExp, err := store.Get(ctx, "expiring")
		Expect(err).NotTo(HaveOccurred())
		Expect(optExp.IsEmpty()).To(BeTrue())

		fake.data["zero-ttl"] = []byte("v")
		fake.ttls["zero-ttl"] = 0
		manyExp, err := store.GetMany(ctx, []string{"expiring", "zero-ttl", "k3"})
		Expect(err).NotTo(HaveOccurred())
		Expect(manyExp).To(HaveLen(1))
		Expect(manyExp).To(HaveKey("k3"))
		delete(fake.data, "expiring")
		delete(fake.ttls, "expiring")
		delete(fake.data, "zero-ttl")
		delete(fake.ttls, "zero-ttl")

		// Delete (single key and multi-key cluster-safe DoMulti DEL)
		Expect(store.Delete(ctx)).NotTo(HaveOccurred())
		Expect(store.Delete(ctx, "k1")).NotTo(HaveOccurred())
		opt, err = store.Get(ctx, "k1")
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsEmpty()).To(BeTrue())
		Expect(store.Delete(ctx, "k3", "k4")).NotTo(HaveOccurred())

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

		fake.rawGen["badgen"] = "xyz"
		_, err = store.GetGeneration(ctx, "badgen")
		Expect(err).To(HaveOccurred())

		// Error paths
		boom := errors.New("valkey down")
		fake.getErr = boom
		_, err = store.Get(ctx, "k2")
		Expect(err).To(HaveOccurred())
		_, err = store.GetMany(ctx, []string{"k2"})
		Expect(err).To(HaveOccurred())
		_, err = store.GetGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		fake.getErr = nil

		fake.setErr = boom
		Expect(store.Set(ctx, "k2", []byte("x"), 0)).To(HaveOccurred())
		Expect(store.SetMany(ctx, map[string][]byte{"k2": []byte("x")}, 0)).To(HaveOccurred())
		fake.setErr = nil

		fake.delErr = boom
		Expect(store.Delete(ctx, "k2")).To(HaveOccurred())
		Expect(store.Delete(ctx, "k2", "k3")).To(HaveOccurred())
		fake.delErr = nil

		fake.incrErr = boom
		_, err = store.BumpGeneration(ctx, "gen")
		Expect(err).To(HaveOccurred())
		fake.incrErr = nil

		Expect(store.Close()).NotTo(HaveOccurred())
		Expect(fake.closed).To(BeTrue())

		// NewStore with unreachable address returns wrapped error cleanly
		_, err = NewStore("", &vk.ClientOption{InitAddress: []string{"127.0.0.1:1"}})
		Expect(err).To(HaveOccurred())

		// NewStore success path using injectable factory
		origFactory := newValkeyClient
		newValkeyClient = func(_ vk.ClientOption) (vk.Client, error) { return fake, nil }
		defer func() { newValkeyClient = origFactory }()
		okStore, err := NewStore("", nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(okStore.Name()).To(Equal("valkey:primary"))
	})

	It("wires ValkeyAutoConfig, YAML config, TLS provider, and config override in Rays container", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().LoadConfigAt(map[string]any{
			"valkey": map[string]any{
				"primary": map[string]any{
					"host": "127.0.0.1",
					"port": 1,
				},
				"secondary": map[string]any{
					"addrs": []string{"127.0.0.1:1"},
				},
			},
		}, "rays.cache.l2")).NotTo(HaveOccurred())

		override := &testValkeyOverride{}
		AddBeamFor(override)
		AddBeamFor(&testValkeyTLS{})
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		engine := GetBeamDefaultInstance[L2StoreEngine]()
		Expect(engine).NotTo(BeNil())

		// Connection attempt fails cleanly (port 1) after applying TLS + override hooks
		_, err := engine.Store("")
		Expect(err).To(HaveOccurred())
		Expect(override.called).To(BeTrue())

		_, err = engine.Store("secondary")
		Expect(err).To(HaveOccurred())

		_, err = engine.Store("fallback")
		Expect(err).To(HaveOccurred())

		emptyProps := &ValkeyConfigurationProperties{}
		Expect(emptyProps.optionsFor("missing").InitAddress).To(Equal([]string{"127.0.0.1:6379"}))
	})

	It("exposes native Valkey PUBLISH/SUBSCRIBE via NativePubSubProvider and handles all edge cases", func() {
		ctx := context.Background()
		fake := newFakeValkeyClient()
		store := NewStoreWithClient("pubsub", fake)
		ps := store.PubSub()
		Expect(ps).NotTo(BeNil())

		// Validation errors
		Expect(ps.Publish(ctx, " ", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
		Expect(ps.Publish(ctx, "t", nil)).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, " ", nil)).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "t", nil)).NotTo(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{nil})).To(HaveOccurred())
		_, err := ps.Subscribe(ctx, " ", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", nil)
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil }, messaging.WithBroadcast(), messaging.WithConsumerGroup("g1"))
		Expect(err).To(HaveOccurred())
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil }, messaging.WithConsumerGroup("g1"))
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingConfigErrorName))

		// Subscribe error propagation
		fake.subErr = errors.New("sub boom")
		_, err = ps.Subscribe(ctx, "rays:inv", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))
		fake.subErr = nil

		// Subscribe, Publish, PublishBatch (including nil ctx) deliver messages
		got := make(chan string, 4)
		//nolint:staticcheck // Intentionally testing nil-context normalization
		sub, err := ps.Subscribe(nil, "rays:inv", func(_ context.Context, m *messaging.Message) Error {
			got <- string(m.Payload)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		Expect(sub.Topic()).To(Equal("rays:inv"))

		//nolint:staticcheck // Intentionally testing nil-context normalization
		Expect(ps.Publish(nil, "rays:inv", messaging.NewMessage("", []byte("v1")))).NotTo(HaveOccurred())
		//nolint:staticcheck // Intentionally testing nil-context normalization
		Expect(ps.PublishBatch(nil, "rays:inv", []*messaging.Message{
			messaging.NewMessage("", []byte("v2")),
			messaging.NewMessage("", []byte("v3")),
		})).NotTo(HaveOccurred())

		Eventually(got, time.Second).Should(Receive(Equal("v1")))
		Eventually(got, time.Second).Should(Receive(Equal("v2")))
		Eventually(got, time.Second).Should(Receive(Equal("v3")))

		// Publish & PublishBatch error propagation
		fake.pubErr = errors.New("pub boom")
		Expect(ps.Publish(ctx, "rays:inv", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
		Expect(ps.PublishBatch(ctx, "rays:inv", []*messaging.Message{messaging.NewMessage("", []byte("x"))})).To(HaveOccurred())
		fake.pubErr = nil

		// Second subscription closed automatically by PubSub.Close
		_, err = ps.Subscribe(ctx, "rays:inv2", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())

		Expect(sub.Close()).NotTo(HaveOccurred())
		Expect(sub.Close()).NotTo(HaveOccurred())

		Expect(ps.Close()).NotTo(HaveOccurred())
		Expect(ps.Close()).NotTo(HaveOccurred())

		// Closed pubsub rejects Publish, PublishBatch, Subscribe
		Expect(ps.Publish(ctx, "t", messaging.NewMessage("", []byte("x"))).Name()).To(Equal(messaging.MessagingClosedErrorName))
		Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{messaging.NewMessage("", []byte("x"))}).Name()).To(Equal(messaging.MessagingClosedErrorName))
		_, err = ps.Subscribe(ctx, "t", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingClosedErrorName))

		// Concurrent Close during SUBSCRIBE closes the new subscription and returns MessagingClosedError
		fake2 := newFakeValkeyClient()
		store2 := NewStoreWithClient("conc", fake2)
		ps2 := store2.PubSub()
		fake2.onSubscribe = func() {
			Expect(ps2.Close()).NotTo(HaveOccurred())
		}
		_, err = ps2.Subscribe(ctx, "conc", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingClosedErrorName))

		Expect(store.Close()).NotTo(HaveOccurred())
		Expect(store2.Close()).NotTo(HaveOccurred())
	})

	It("bounds Dedicate acquisition under pool exhaustion, auto-reconnects dropped pipes, and supports closing from handler", func() {
		ctx := context.Background()

		// 1. Bounded Dedicate() with BlockingPoolSize: 1 — second Subscribe times out cleanly & late slot is released!
		poolFake := newFakeValkeyClient()
		poolFake.poolSlots = make(chan struct{}, 1)
		poolStore := NewStoreWithClient("pool1", poolFake)
		poolPS := poolStore.PubSub().(*valkeyPubSub)
		poolPS.subscribeTimeout = 30 * time.Millisecond

		// Already-canceled context fails immediately before calling Dedicate
		preCanceled, cancelPre := context.WithCancel(ctx)
		cancelPre()
		_, err := poolPS.Subscribe(preCanceled, "t0", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))

		sub1, err := poolPS.Subscribe(ctx, "t1", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())

		// Second and third topics block on Dedicate (pool cap 1) and time out cleanly via bounded subscribeTimeout,
		// while at most ONE background Dedicate() call is outstanding on the adapter!
		_, err = poolPS.Subscribe(context.Background(), "t2", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))

		_, err = poolPS.Subscribe(context.Background(), "t3", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))
		// Only 2 total Dedicate calls (1 for sub1 + 1 single-flight pending waiter), NOT 3!
		Expect(poolFake.dedicateCalls.Load()).To(Equal(int32(2)))

		// Closing sub1 frees the slot; runDedicate sees zero remaining waiters and releases the late slot cleanly!
		Expect(sub1.Close()).NotTo(HaveOccurred())
		Eventually(poolFake.releasedPool.Load, time.Second).Should(Equal(int32(2)))

		// Two queued waiters under pool exhaustion: releasing the slot serves both sequentially (covers keepGoing=true)
		subA, err := poolPS.Subscribe(ctx, "tA", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())
		poolPS.subscribeTimeout = time.Second
		var wgPool sync.WaitGroup
		readySubs := make(chan messaging.Subscription, 2)
		var errB, errC Error
		wgPool.Add(2)
		go func() {
			defer wgPool.Done()
			var s messaging.Subscription
			s, errB = poolPS.Subscribe(ctx, "tB", func(_ context.Context, _ *messaging.Message) Error { return nil })
			if s != nil {
				readySubs <- s
			}
		}()
		go func() {
			defer wgPool.Done()
			var s messaging.Subscription
			s, errC = poolPS.Subscribe(ctx, "tC", func(_ context.Context, _ *messaging.Message) Error { return nil })
			if s != nil {
				readySubs <- s
			}
		}()
		Eventually(func() int {
			poolPS.mu.Lock()
			defer poolPS.mu.Unlock()
			return len(poolPS.dedicateWaiters)
		}, time.Second).Should(Equal(2))
		Expect(subA.Close()).NotTo(HaveOccurred())
		var firstSub messaging.Subscription
		Eventually(readySubs, time.Second).Should(Receive(&firstSub))
		Expect(firstSub.Close()).NotTo(HaveOccurred())
		var secondSub messaging.Subscription
		Eventually(readySubs, time.Second).Should(Receive(&secondSub))
		Expect(secondSub.Close()).NotTo(HaveOccurred())
		wgPool.Wait()
		Expect(errB).NotTo(HaveOccurred())
		Expect(errC).NotTo(HaveOccurred())

		// Exercise acquireDedicated on closed pubsub and late-handoff drain when waiter is already popped
		Expect(poolStore.Close()).NotTo(HaveOccurred())
		_, err = poolPS.acquireDedicated(ctx, "closed-topic")
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(messaging.MessagingClosedErrorName))

		// Cover removeDedicateWaiter returning false + async late-handoff release deterministically:
		// cancel the context while the popped waiter channel is still empty so ctx.Done() always wins select,
		// then send the late binding after acquireDedicated returns and verify async release.
		lateFake := newFakeValkeyClient()
		lateStore := NewStoreWithClient("late", lateFake)
		latePS := lateStore.PubSub().(*valkeyPubSub)
		alreadyCanceled, cancelAlready := context.WithCancel(ctx)
		latePS.mu.Lock()
		latePS.dedicateActive = true // prevent runDedicate so we can simulate a popped waiter cleanly
		latePS.mu.Unlock()
		poppedWaiter := make(chan chan dedicatedBinding, 1)
		go func() {
			Eventually(func() int {
				latePS.mu.Lock()
				defer latePS.mu.Unlock()
				return len(latePS.dedicateWaiters)
			}, time.Second).Should(Equal(1))
			latePS.mu.Lock()
			w := latePS.dedicateWaiters[0]
			latePS.dedicateWaiters = nil
			latePS.dedicateActive = false
			latePS.mu.Unlock()
			poppedWaiter <- w
			cancelAlready()
		}()
		_, err = latePS.acquireDedicated(alreadyCanceled, "late-drain")
		Expect(err).To(HaveOccurred())
		var lateW chan dedicatedBinding
		Eventually(poppedWaiter, time.Second).Should(Receive(&lateW))
		lateW <- dedicatedBinding{release: func() { lateFake.releasedPool.Add(1) }}
		Eventually(lateFake.releasedPool.Load, time.Second).Should(Equal(int32(1)))
		Expect(lateStore.Close()).NotTo(HaveOccurred())

		// Deterministically cover watch() returning when subscription is canceled after receiving hookDone error
		watchCtx, watchCancel := context.WithCancel(ctx)
		watchSub := &valkeySubscription{
			parent: latePS,
			ctx:    watchCtx,
			cancel: watchCancel,
			done:   make(chan struct{}),
			topic:  "watch-cancel",
		}
		hookCh := make(chan error)
		go watchSub.watch(hookCh)
		hookCh <- errors.New("dropped before cancel")
		watchCancel()
		close(hookCh)
		Eventually(watchSub.done, time.Second).Should(BeClosed())

		// 2. Dropped dedicated connection triggers automatic resubscribe with backoff
		reconnFake := newFakeValkeyClient()
		reconnStore := NewStoreWithClient("reconn", reconnFake)
		reconnPS := reconnStore.PubSub().(*valkeyPubSub)
		reconnPS.reconnectBase = 5 * time.Millisecond
		reconnPS.reconnectMax = 10 * time.Millisecond

		got := make(chan string, 4)
		reconnSub, err := reconnPS.Subscribe(ctx, "reconn:ch", func(_ context.Context, m *messaging.Message) Error {
			got <- string(m.Payload)
			return nil
		})
		Expect(err).NotTo(HaveOccurred())

		Expect(reconnPS.Publish(ctx, "reconn:ch", messaging.NewMessage("", []byte("before")))).NotTo(HaveOccurred())
		Eventually(got, time.Second).Should(Receive(Equal("before")))

		// Fail the first reconnect attempt, succeed on the second!
		var reconnAttempts atomic.Int32
		reconnFake.subErrFn = func() error {
			if reconnAttempts.Add(1) == 1 {
				return errors.New("temporary down")
			}
			return nil
		}
		reconnFake.dropChannel("reconn:ch", errors.New("pipe reset"))
		Eventually(reconnAttempts.Load, time.Second).Should(BeNumerically(">=", int32(2)))
		Eventually(func() int { return reconnFake.subCount("reconn:ch") }, time.Second).Should(BeNumerically(">=", 1))

		Expect(reconnPS.Publish(ctx, "reconn:ch", messaging.NewMessage("", []byte("after")))).NotTo(HaveOccurred())
		Eventually(got, time.Second).Should(Receive(Equal("after")))

		// Drop pipe again while reconnect keeps failing, then Close() aborts backoff cleanly
		reconnFake.subErrFn = func() error { return errors.New("still down") }
		reconnFake.dropChannel("reconn:ch", errors.New("pipe reset 2"))
		time.Sleep(15 * time.Millisecond)
		Expect(reconnSub.Close()).NotTo(HaveOccurred())
		Eventually(reconnSub.(*valkeySubscription).done, time.Second).Should(BeClosed())

		// Close racing with successful reconnect (installCurrent returns false -> tears down dc)
		raceFake := newFakeValkeyClient()
		raceStore := NewStoreWithClient("race", raceFake)
		racePS := raceStore.PubSub().(*valkeyPubSub)
		racePS.reconnectBase = 5 * time.Millisecond
		racePS.reconnectMax = 10 * time.Millisecond

		var raceSub messaging.Subscription
		raceSub, err = racePS.Subscribe(ctx, "race:ch", func(_ context.Context, _ *messaging.Message) Error { return nil })
		Expect(err).NotTo(HaveOccurred())
		raceFake.onSubscribe = func() {
			Expect(raceSub.Close()).NotTo(HaveOccurred())
		}
		raceFake.dropChannel("race:ch", errors.New("drop for race"))
		Eventually(raceSub.(*valkeySubscription).done, time.Second).Should(BeClosed())
		Expect(raceStore.Close()).NotTo(HaveOccurred())

		// 3. Closing subscription from inside OnMessage does not deadlock, and post-close OnMessage is ignored
		selfFake := newFakeValkeyClient()
		selfStore := NewStoreWithClient("self", selfFake)
		selfPS := selfStore.PubSub()
		handlerDone := make(chan struct{})
		var selfSub messaging.Subscription
		var capturedHook func(vk.PubSubMessage)
		selfSub, err = selfPS.Subscribe(ctx, "self:ch", func(_ context.Context, _ *messaging.Message) Error {
			Expect(selfSub.Close()).NotTo(HaveOccurred())
			close(handlerDone)
			return nil
		})
		Expect(err).NotTo(HaveOccurred())
		selfFake.subMu.Lock()
		dcRef := selfFake.subs["self:ch"][0]
		selfFake.subMu.Unlock()
		dcRef.mu.Lock()
		capturedHook = dcRef.hooks.OnMessage
		dcRef.mu.Unlock()

		Expect(selfPS.Publish(ctx, "self:ch", messaging.NewMessage("", []byte("boom")))).NotTo(HaveOccurred())
		Eventually(handlerDone, time.Second).Should(BeClosed())
		Eventually(selfSub.(*valkeySubscription).done, time.Second).Should(BeClosed())
		// Late OnMessage invocation after Close is safely ignored
		capturedHook(vk.PubSubMessage{Channel: "self:ch", Message: "late"})

		Expect(reconnStore.Close()).NotTo(HaveOccurred())
		Expect(selfStore.Close()).NotTo(HaveOccurred())
	})
})
