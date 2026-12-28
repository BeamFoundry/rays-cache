package valkey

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
	getErr      error
	setErr      error
	delErr      error
	incrErr     error
	pubErr      error
	subErr      error
	onSubscribe func()
	data        map[string][]byte
	ttls        map[string]int64
	gens        map[string]int64
	rawGen      map[string]string
	subs        map[string][]*fakeDedicatedValkeyClient
	subMu       sync.Mutex
	closed      bool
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
	dc := &fakeDedicatedValkeyClient{parent: f}
	return dc, func() {}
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
})
