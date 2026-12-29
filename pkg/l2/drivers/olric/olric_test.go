package olric

import (
	"context"
	"crypto/tls"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	olriclib "github.com/olric-data/olric"
	olricconfig "github.com/olric-data/olric/config"
	"github.com/olric-data/olric/stats"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestOlricDriver(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Olric L2 Driver Suite")
}

// --- Test Fakes ---

type fakeGetResp struct {
	byteErr error
	intErr  error
	bytes   []byte
	intVal  int64
	ttlMs   int64
}

func (r *fakeGetResp) Byte() ([]byte, error) { return r.bytes, r.byteErr }
func (r *fakeGetResp) Int64() (int64, error) { return r.intVal, r.intErr }
func (r *fakeGetResp) TTL() int64            { return r.ttlMs }

type fakeDMapEntry struct {
	val   []byte
	intV  int64
	ttlMs int64
	isInt bool
}

type fakeDMap struct {
	entries  map[string]fakeDMapEntry
	rawResps map[string]*fakeGetResp
	nowFunc  func() time.Time
	getErr   error
	putErr   error
	delErr   error
	incrErr  error
	closeErr error
	lastOpts []olriclib.PutOption
	mu       sync.Mutex
	closed   bool
}

func newFakeDMap(nowFunc func() time.Time) *fakeDMap {
	return &fakeDMap{
		entries:  make(map[string]fakeDMapEntry),
		rawResps: make(map[string]*fakeGetResp),
		nowFunc:  nowFunc,
	}
}

func (d *fakeDMap) Put(_ context.Context, key string, value any, options ...olriclib.PutOption) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.putErr != nil {
		return d.putErr
	}
	d.lastOpts = append([]olriclib.PutOption(nil), options...)
	var raw []byte
	if b, ok := value.([]byte); ok {
		raw = append([]byte(nil), b...)
	}
	var ttlMs int64
	if len(options) > 0 {
		// Record a positive TTL timestamp relative to nowFunc so TTL reporting is exercised.
		ttlMs = d.nowFunc().Add(10 * time.Second).UnixMilli()
	}
	d.entries[key] = fakeDMapEntry{val: raw, ttlMs: ttlMs}
	return nil
}

func (d *fakeDMap) Get(_ context.Context, key string) (olricGetResponse, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.getErr != nil {
		return nil, d.getErr
	}
	if resp, ok := d.rawResps[key]; ok {
		return resp, nil
	}
	e, ok := d.entries[key]
	if !ok {
		return nil, olriclib.ErrKeyNotFound
	}
	return &fakeGetResp{bytes: e.val, intVal: e.intV, ttlMs: e.ttlMs}, nil
}

func (d *fakeDMap) Delete(_ context.Context, keys ...string) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.delErr != nil {
		return 0, d.delErr
	}
	removed := 0
	for _, k := range keys {
		if _, ok := d.entries[k]; ok {
			delete(d.entries, k)
			removed++
		}
	}
	return removed, nil
}

func (d *fakeDMap) Incr(_ context.Context, key string, delta int) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.incrErr != nil {
		return 0, d.incrErr
	}
	cur := int64(0)
	if e, ok := d.entries[key]; ok && e.isInt {
		cur = e.intV
	}
	next := cur + int64(delta)
	d.entries[key] = fakeDMapEntry{intV: next, isInt: true}
	return int(next), nil
}

func (d *fakeDMap) Close(_ context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	return d.closeErr
}

type fakeSubConn struct {
	ch         chan *goredis.Message
	receiveErr error
	closeErr   error
	receiveFn  func(ctx context.Context) (any, error)
	closed     bool
	mu         sync.Mutex
}

func newFakeSubConn() *fakeSubConn {
	return &fakeSubConn{ch: make(chan *goredis.Message, 8)}
}

func (c *fakeSubConn) Receive(ctx context.Context) (any, error) {
	if c.receiveFn != nil {
		return c.receiveFn(ctx)
	}
	if c.receiveErr != nil {
		return nil, c.receiveErr
	}
	return &goredis.Subscription{Kind: "subscribe", Count: 1}, nil
}

func (c *fakeSubConn) Channel(_ ...goredis.ChannelOption) <-chan *goredis.Message {
	return c.ch
}

func (c *fakeSubConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		close(c.ch)
	}
	return c.closeErr
}

type fakePubSubClient struct {
	pubErr   error
	subConns map[string][]*fakeSubConn
	nextSub  func(channel string) *fakeSubConn
	mu       sync.Mutex
}

func newFakePubSubClient() *fakePubSubClient {
	return &fakePubSubClient{
		subConns: make(map[string][]*fakeSubConn),
	}
}

func (p *fakePubSubClient) Publish(_ context.Context, channel string, message any) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pubErr != nil {
		return 0, p.pubErr
	}
	var payload string
	switch v := message.(type) {
	case []byte:
		payload = string(v)
	case string:
		payload = v
	}
	conns := p.subConns[channel]
	for _, conn := range conns {
		conn.mu.Lock()
		if !conn.closed {
			conn.ch <- &goredis.Message{Channel: channel, Payload: payload}
		}
		conn.mu.Unlock()
	}
	return int64(len(conns)), nil
}

func (p *fakePubSubClient) Subscribe(ctx context.Context, channels ...string) *goredis.PubSub {
	raw := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1"})
	return raw.Subscribe(ctx, channels...)
}

func (p *fakePubSubClient) openFakeSub(_ context.Context, chName string) olricSubscriptionConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	var conn *fakeSubConn
	if p.nextSub != nil {
		conn = p.nextSub(chName)
	} else {
		conn = newFakeSubConn()
	}
	p.subConns[chName] = append(p.subConns[chName], conn)
	return conn
}

type fakeInternalClient struct {
	dmaps       map[string]*fakeDMap
	dmapErrs    map[string]error
	ps          *fakePubSubClient
	psErr       error
	closeErr    error
	nowFunc     func() time.Time
	lastPSOpts  []olriclib.PubSubOption
	newDMapCall int
	mu          sync.Mutex
	closed      bool
}

func newFakeInternalClient(nowFunc func() time.Time) *fakeInternalClient {
	return &fakeInternalClient{
		dmaps:    make(map[string]*fakeDMap),
		dmapErrs: make(map[string]error),
		ps:       newFakePubSubClient(),
		nowFunc:  nowFunc,
	}
}

func (c *fakeInternalClient) NewDMap(name string, _ ...olriclib.DMapOption) (olricDMap, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.newDMapCall++
	if err, ok := c.dmapErrs[name]; ok {
		return nil, err
	}
	if dm, ok := c.dmaps[name]; ok {
		return dm, nil
	}
	dm := newFakeDMap(c.nowFunc)
	c.dmaps[name] = dm
	return dm, nil
}

func (c *fakeInternalClient) NewPubSub(opts ...olriclib.PubSubOption) (olricPubSubClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lastPSOpts = append([]olriclib.PubSubOption(nil), opts...)
	if c.psErr != nil {
		return nil, c.psErr
	}
	return c.ps, nil
}

func (c *fakeInternalClient) Close(_ context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return c.closeErr
}

// stubExternalDMap / stubExternalClient exercise the thin adapter types over real olriclib interfaces.
type stubExternalDMap struct {
	putErr   error
	getErr   error
	delErr   error
	incrErr  error
	closeErr error
}

func (d *stubExternalDMap) Name() string { return "stub" }
func (d *stubExternalDMap) Put(_ context.Context, _ string, _ any, _ ...olriclib.PutOption) error {
	return d.putErr
}

func (d *stubExternalDMap) Get(_ context.Context, _ string) (*olriclib.GetResponse, error) {
	if d.getErr != nil {
		return nil, d.getErr
	}
	return &olriclib.GetResponse{}, nil
}

func (d *stubExternalDMap) Delete(_ context.Context, _ ...string) (int, error) {
	return 1, d.delErr
}

func (d *stubExternalDMap) Incr(_ context.Context, _ string, delta int) (int, error) {
	return delta, d.incrErr
}
func (d *stubExternalDMap) Decr(_ context.Context, _ string, _ int) (int, error) { return 0, nil }
func (d *stubExternalDMap) GetPut(_ context.Context, _ string, _ any) (*olriclib.GetResponse, error) {
	return &olriclib.GetResponse{}, nil
}

func (d *stubExternalDMap) CompareAndSwap(_ context.Context, _ string, _ []byte, _ any, _ ...olriclib.PutOption) (bool, *olriclib.GetResponse, error) {
	return false, &olriclib.GetResponse{}, nil
}

func (d *stubExternalDMap) IncrByFloat(_ context.Context, _ string, _ float64) (float64, error) {
	return 0, nil
}
func (d *stubExternalDMap) Expire(_ context.Context, _ string, _ time.Duration) error { return nil }
func (d *stubExternalDMap) Lock(_ context.Context, _ string, _ time.Duration) (olriclib.LockContext, error) {
	return nil, errors.New("unused")
}

func (d *stubExternalDMap) LockWithTimeout(_ context.Context, _ string, _, _ time.Duration) (olriclib.LockContext, error) {
	return nil, errors.New("unused")
}

func (d *stubExternalDMap) Scan(_ context.Context, _ ...olriclib.ScanOption) (olriclib.Iterator, error) {
	return nil, errors.New("unused")
}
func (d *stubExternalDMap) Destroy(_ context.Context) error { return nil }
func (d *stubExternalDMap) Pipeline(_ ...olriclib.PipelineOption) (*olriclib.DMapPipeline, error) {
	return nil, errors.New("unused")
}
func (d *stubExternalDMap) Close(_ context.Context) error { return d.closeErr }

type stubExternalClient struct {
	dm       *stubExternalDMap
	dmapErr  error
	ps       *olriclib.PubSub
	psErr    error
	closeErr error
}

func (c *stubExternalClient) NewDMap(_ string, _ ...olriclib.DMapOption) (olriclib.DMap, error) {
	if c.dmapErr != nil {
		return nil, c.dmapErr
	}
	if c.dm == nil {
		c.dm = &stubExternalDMap{}
	}
	return c.dm, nil
}

func (c *stubExternalClient) NewPubSub(_ ...olriclib.PubSubOption) (*olriclib.PubSub, error) {
	if c.psErr != nil {
		return nil, c.psErr
	}
	return c.ps, nil
}

func (c *stubExternalClient) Stats(_ context.Context, _ string, _ ...olriclib.StatsOption) (stats.Stats, error) {
	return stats.Stats{}, nil
}

func (c *stubExternalClient) Ping(_ context.Context, _, _ string) (string, error) { return "PONG", nil }

func (c *stubExternalClient) RoutingTable(_ context.Context) (olriclib.RoutingTable, error) {
	return olriclib.RoutingTable{}, nil
}

func (c *stubExternalClient) Members(_ context.Context) ([]olriclib.Member, error) { return nil, nil }
func (c *stubExternalClient) RefreshMetadata(_ context.Context) error              { return nil }
func (c *stubExternalClient) Close(_ context.Context) error                        { return c.closeErr }

type testOlricOverride struct {
	Component
	instance string
	called   bool
}

func (o *testOlricOverride) OlricConfigOverride(instance string, options *olricconfig.Client) {
	o.called = true
	o.instance = instance
	options.PoolSize = 42
}

type testOlricEmbeddedOverride struct {
	Component
	instance string
	called   bool
}

func (o *testOlricEmbeddedOverride) OlricEmbeddedConfigOverride(instance string, cfg *olricconfig.Config) {
	o.called = true
	o.instance = instance
	cfg.ReplicaCount = 3
}

type testOlricTLSProvider struct {
	Component
	tlsCfg   *tls.Config
	instance string
	called   bool
}

func (p *testOlricTLSProvider) OlricTLSConfig(instance string) *tls.Config {
	p.called = true
	p.instance = instance
	return p.tlsCfg
}

var _ = Describe("Olric L2 Driver", func() {
	var (
		ctx     context.Context
		baseNow time.Time
		nowFn   func() time.Time
	)

	BeforeEach(func() {
		ctx = context.Background()
		baseNow = time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
		nowFn = func() time.Time { return baseNow }
	})

	Describe("Configuration helpers", func() {
		It("resolves client and embedded modes and rejects invalid modes", func() {
			var def olricInstanceConfig
			mode, err := def.resolvedMode()
			Expect(err).NotTo(HaveOccurred())
			Expect(mode).To(Equal(ModeClient))

			emb := olricInstanceConfig{mode: " EMBEDDED "}
			mode, err = emb.resolvedMode()
			Expect(err).NotTo(HaveOccurred())
			Expect(mode).To(Equal(ModeEmbedded))

			bad := olricInstanceConfig{mode: "standalone"}
			_, err = bad.resolvedMode()
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("invalid olric mode"))
		})

		It("resolves DMaps, addrs, timeouts, and client options cleanly", func() {
			var def olricInstanceConfig
			Expect(def.resolvedDMap()).To(Equal(defaultDMap))
			Expect(def.resolvedMetaDMap()).To(Equal(defaultDMap))
			Expect(def.resolvedAddrs()).To(Equal([]string{"127.0.0.1:3320"}))
			Expect(def.resolvedStartTimeout()).To(Equal(time.Duration(0)))
			Expect(def.resolvedShutdownTimeout()).To(Equal(time.Duration(0)))

			cfg := olricInstanceConfig{
				host:                      "10.0.0.5",
				port:                      new(4420),
				dmap:                      "app-cache",
				metaDmap:                  "app-meta",
				password:                  "secret",
				dialTimeout:               new(2 * time.Second),
				readTimeout:               new(3 * time.Second),
				writeTimeout:              new(4 * time.Second),
				poolSize:                  new(25),
				minIdleConns:              new(5),
				maxRetries:                new(4),
				routingTableFetchInterval: new(30 * time.Second),
				startTimeout:              new(8 * time.Second),
				shutdownTimeout:           new(6 * time.Second),
			}
			Expect(cfg.resolvedDMap()).To(Equal("app-cache"))
			Expect(cfg.resolvedMetaDMap()).To(Equal("app-meta"))
			Expect(cfg.resolvedAddrs()).To(Equal([]string{"10.0.0.5:4420"}))
			Expect(cfg.resolvedStartTimeout()).To(Equal(8 * time.Second))
			Expect(cfg.resolvedShutdownTimeout()).To(Equal(6 * time.Second))

			clientCfg := cfg.toClientConfig()
			Expect(clientCfg.DialTimeout).To(Equal(2 * time.Second))
			Expect(clientCfg.ReadTimeout).To(Equal(3 * time.Second))
			Expect(clientCfg.WriteTimeout).To(Equal(4 * time.Second))
			Expect(clientCfg.PoolSize).To(Equal(25))
			Expect(clientCfg.MinIdleConns).To(Equal(5))
			Expect(clientCfg.MaxRetries).To(Equal(4))
			Expect(clientCfg.Authentication.Password).To(Equal("secret"))

			// Cover nil Authentication branch in applyClientSettings.
			bareClient := &olricconfig.Client{}
			cfg.applyClientSettings(bareClient)
			Expect(bareClient.Authentication).NotTo(BeNil())
			Expect(bareClient.Authentication.Password).To(Equal("secret"))

			Expect(cfg.clusterClientOptions(clientCfg)).To(HaveLen(2))

			multi := olricInstanceConfig{addrs: []string{"n1:3320", "n2:3320"}}
			Expect(multi.resolvedAddrs()).To(Equal([]string{"n1:3320", "n2:3320"}))
		})

		It("validates numeric and duration settings and rejects invalid values", func() {
			// Valid default & sentinel values
			valid := olricInstanceConfig{
				port:                      new(3320),
				bindPort:                  new(3320),
				memberlistBindPort:        new(3322),
				poolSize:                  new(10),
				minIdleConns:              new(0),
				maxRetries:                new(-1),
				replicaCount:              new(1),
				partitionCount:            new(uint64(271)),
				dialTimeout:               new(time.Second),
				readTimeout:               new(time.Duration(-1)),
				writeTimeout:              new(time.Duration(-1)),
				routingTableFetchInterval: new(time.Minute),
				startTimeout:              new(5 * time.Second),
				shutdownTimeout:           new(5 * time.Second),
			}
			mode, err := valid.validate()
			Expect(err).NotTo(HaveOccurred())
			Expect(mode).To(Equal(ModeClient))

			invalidCases := []olricInstanceConfig{
				{mode: "bad"},
				{port: new(0)},
				{port: new(-1)},
				{port: new(70000)},
				{bindPort: new(-1)},
				{memberlistBindPort: new(0)},
				{poolSize: new(-1)},
				{minIdleConns: new(-1)},
				{maxRetries: new(-2)},
				{replicaCount: new(0)},
				{replicaCount: new(-1)},
				{partitionCount: new(uint64(0))},
				{dialTimeout: new(-time.Second)},
				{readTimeout: new(-2 * time.Second)},
				{writeTimeout: new(-2 * time.Second)},
				{routingTableFetchInterval: new(time.Duration(0))},
				{startTimeout: new(time.Duration(0))},
				{shutdownTimeout: new(-time.Second)},
				{mode: ModeEmbedded, environment: "mars"},
			}
			for _, tc := range invalidCases {
				_, vErr := tc.validate()
				Expect(vErr).To(HaveOccurred())
				Expect(vErr.Name()).To(Equal(CacheConfigErrorName))
			}

			// OlricConfigurationProperties.validate catches any invalid named instance.
			badProps := &OlricConfigurationProperties{
				olric: map[string]olricInstanceConfig{
					"broken": {port: new(-1)},
				},
			}
			Expect(badProps.validate()).To(HaveOccurred())
		})

		It("builds embedded config from environment or configFile and rejects invalid values", func() {
			cfg := olricInstanceConfig{
				environment:        "lan",
				bindAddr:           "127.0.0.1",
				bindPort:           new(4320),
				memberlistBindAddr: "127.0.0.1",
				memberlistBindPort: new(4322),
				peers:              []string{"127.0.0.1:4323"},
				replicaCount:       new(2),
				partitionCount:     new(uint64(128)),
				logLevel:           "warn",
				password:           "topsecret",
			}
			emb, err := cfg.toEmbeddedConfig()
			Expect(err).NotTo(HaveOccurred())
			Expect(emb.BindAddr).To(Equal("127.0.0.1"))
			Expect(emb.BindPort).To(Equal(4320))
			Expect(emb.MemberlistConfig.BindAddr).To(Equal("127.0.0.1"))
			Expect(emb.MemberlistConfig.BindPort).To(Equal(4322))
			Expect(emb.MemberlistConfig.AdvertisePort).To(Equal(4322))
			Expect(emb.Peers).To(Equal([]string{"127.0.0.1:4323"}))
			Expect(emb.ReplicaCount).To(Equal(2))
			Expect(emb.PartitionCount).To(Equal(uint64(128)))
			Expect(emb.LogLevel).To(Equal("WARN"))
			Expect(emb.Authentication.Password).To(Equal("topsecret"))
			Expect(emb.Client.Authentication.Password).To(Equal("topsecret"))

			// Default local + wan environments
			var def olricInstanceConfig
			embDef, err := def.toEmbeddedConfig()
			Expect(err).NotTo(HaveOccurred())
			Expect(embDef).NotTo(BeNil())

			wanCfg := olricInstanceConfig{environment: "wan"}
			embWan, err := wanCfg.toEmbeddedConfig()
			Expect(err).NotTo(HaveOccurred())
			Expect(embWan).NotTo(BeNil())

			// Invalid environment
			badEnv := olricInstanceConfig{environment: "mars"}
			_, err = badEnv.toEmbeddedConfig()
			Expect(err).To(HaveOccurred())

			// configFile success (including nil Client/Authentication initialization) and error
			origLoad := loadOlricConfigFile
			defer func() { loadOlricConfigFile = origLoad }()

			loadOlricConfigFile = func(file string) (*olricconfig.Config, error) {
				if file == "bad.yaml" {
					return nil, errors.New("file missing")
				}
				return &olricconfig.Config{BindAddr: "127.0.0.1", BindPort: 3320}, nil
			}
			_, err = (&olricInstanceConfig{configFile: "bad.yaml"}).toEmbeddedConfig()
			Expect(err).To(HaveOccurred())

			loaded, err := (&olricInstanceConfig{configFile: "ok.yaml", password: "pw"}).toEmbeddedConfig()
			Expect(err).NotTo(HaveOccurred())
			Expect(loaded.Client).NotTo(BeNil())
			Expect(loaded.Authentication).NotTo(BeNil())
			Expect(loaded.Authentication.Password).To(Equal("pw"))
		})

		It("falls back to primary and default in OlricConfigurationProperties", func() {
			props := &OlricConfigurationProperties{
				olric: map[string]olricInstanceConfig{
					"primary": {dmap: "prim"},
					"other":   {dmap: "oth"},
				},
			}
			otherCfg := props.configFor("other")
			Expect(otherCfg.resolvedDMap()).To(Equal("oth"))
			missingCfg := props.configFor("missing")
			Expect(missingCfg.resolvedDMap()).To(Equal("prim"))

			emptyProps := &OlricConfigurationProperties{}
			emptyCfg := emptyProps.configFor("missing")
			Expect(emptyCfg.resolvedDMap()).To(Equal(defaultDMap))
		})
	})

	Describe("Key encoding and TTL helpers", func() {
		It("passes safe keys <= 255 bytes through and hashes empty, oversized, and prefix-colliding keys", func() {
			Expect(encodeOlricKey("users:g1:42")).To(Equal("users:g1:42"))
			exact255 := strings.Repeat("a", maxOlricKeyLength)
			Expect(encodeOlricKey(exact255)).To(Equal(exact255))

			over := strings.Repeat("b", maxOlricKeyLength+1)
			hashed := encodeOlricKey(over)
			Expect(hashed).To(HavePrefix(olricHashPrefix))
			Expect(len(hashed)).To(BeNumerically("<=", maxOlricKeyLength))
			Expect(encodeOlricKey(over)).To(Equal(hashed))

			Expect(encodeOlricKey("")).To(HavePrefix(olricHashPrefix))
			Expect(encodeOlricKey(olricHashPrefix + "spoof")).To(HavePrefix(olricHashPrefix))
			Expect(encodeOlricKey(olricHashPrefix + "spoof")).NotTo(Equal(olricHashPrefix + "spoof"))
		})

		It("clamps positive sub-millisecond TTLs to 1ms while preserving 0 and >=1ms", func() {
			Expect(pxTTL(0)).To(Equal(time.Duration(0)))
			Expect(pxTTL(-5 * time.Second)).To(Equal(-5 * time.Second))
			Expect(pxTTL(200 * time.Microsecond)).To(Equal(time.Millisecond))
			Expect(pxTTL(time.Millisecond)).To(Equal(time.Millisecond))
			Expect(pxTTL(2 * time.Second)).To(Equal(2 * time.Second))
		})

		It("decodes entry TTLs accurately and treats negative/elapsed expiries as misses", func() {
			// Persistent (ttlMs == 0)
			e, ok, err := entryFromResponse(&fakeGetResp{bytes: []byte("v"), ttlMs: 0}, baseNow)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue())
			Expect(e.Value).To(Equal([]byte("v")))
			Expect(e.HasTTL).To(BeFalse())

			// Positive remaining TTL
			futureMs := baseNow.Add(5 * time.Second).UnixMilli()
			e, ok, err = entryFromResponse(&fakeGetResp{bytes: []byte("v2"), ttlMs: futureMs}, baseNow)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeTrue())
			Expect(e.HasTTL).To(BeTrue())
			Expect(e.TTL).To(Equal(5 * time.Second))

			// Already expired (ttlMs <= now)
			pastMs := baseNow.Add(-time.Second).UnixMilli()
			_, ok, err = entryFromResponse(&fakeGetResp{bytes: []byte("v3"), ttlMs: pastMs}, baseNow)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse())

			// Negative TTL
			_, ok, err = entryFromResponse(&fakeGetResp{bytes: []byte("v4"), ttlMs: -1}, baseNow)
			Expect(err).NotTo(HaveOccurred())
			Expect(ok).To(BeFalse())

			// Byte() error
			_, _, err = entryFromResponse(&fakeGetResp{byteErr: errors.New("corrupt")}, baseNow)
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("L2Store operations", func() {
		var (
			fakeClient *fakeInternalClient
			store      *Store
		)

		BeforeEach(func() {
			fakeClient = newFakeInternalClient(nowFn)
			var err Error
			store, err = newStoreFromInternalClient("olric:test", fakeClient, nil, "data", "meta", "", defaultShutdownTimeout)
			Expect(err).NotTo(HaveOccurred())
			store.nowFunc = nowFn
		})

		It("supports Set, Get (hit, miss, TTL, expired, decode error, backend error), and Delete", func() {
			Expect(store.Name()).To(Equal("olric:test"))
			Expect(store.PubSub()).NotTo(BeNil())

			// Cover nil nowFunc fallback too.
			store.nowFunc = nil
			Expect(store.now().IsZero()).To(BeFalse())
			store.nowFunc = nowFn

			// Miss
			opt, err := store.Get(ctx, "missing")
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.IsPresent()).To(BeFalse())

			// Set without TTL + Get
			Expect(store.Set(ctx, "k1", []byte("v1"), 0)).NotTo(HaveOccurred())
			opt, err = store.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			entry, ok := opt.Get()
			Expect(ok).To(BeTrue())
			Expect(entry.Value).To(Equal([]byte("v1")))
			Expect(entry.HasTTL).To(BeFalse())

			// Set with TTL + Get
			Expect(store.Set(ctx, "k2", []byte("v2"), 10*time.Second)).NotTo(HaveOccurred())
			opt, err = store.Get(ctx, "k2")
			Expect(err).NotTo(HaveOccurred())
			entry, ok = opt.Get()
			Expect(ok).To(BeTrue())
			Expect(entry.Value).To(Equal([]byte("v2")))
			Expect(entry.HasTTL).To(BeTrue())
			Expect(entry.TTL).To(Equal(10 * time.Second))

			// Expired entry returned from DMap treated as miss
			dataDM := fakeClient.dmaps["data"]
			dataDM.rawResps["expired"] = &fakeGetResp{bytes: []byte("old"), ttlMs: baseNow.Add(-time.Second).UnixMilli()}
			opt, err = store.Get(ctx, "expired")
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.IsPresent()).To(BeFalse())

			// Decode error from GetResponse
			dataDM.rawResps["corrupt"] = &fakeGetResp{byteErr: errors.New("decode fail")}
			_, err = store.Get(ctx, "corrupt")
			Expect(err).To(HaveOccurred())

			// Backend Get error
			dataDM.getErr = errors.New("get boom")
			_, err = store.Get(ctx, "k1")
			Expect(err).To(HaveOccurred())
			dataDM.getErr = nil

			// Backend Put error
			dataDM.putErr = errors.New("put boom")
			Expect(store.Set(ctx, "k1", []byte("x"), 0)).To(HaveOccurred())
			dataDM.putErr = nil

			// Delete empty, success, and error
			Expect(store.Delete(ctx)).NotTo(HaveOccurred())
			Expect(store.Delete(ctx, "k1", "k2")).NotTo(HaveOccurred())
			opt, err = store.Get(ctx, "k1")
			Expect(err).NotTo(HaveOccurred())
			Expect(opt.IsPresent()).To(BeFalse())

			dataDM.delErr = errors.New("del boom")
			Expect(store.Delete(ctx, "k1")).To(HaveOccurred())
			dataDM.delErr = nil
		})

		It("supports GetMany and SetMany for empty, single, multi-key, and error paths", func() {
			// Empty
			res, err := store.GetMany(ctx, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(BeEmpty())
			Expect(store.SetMany(ctx, nil, 0)).NotTo(HaveOccurred())

			// Single key
			Expect(store.SetMany(ctx, map[string][]byte{"only": []byte("one")}, time.Second)).NotTo(HaveOccurred())
			res, err = store.GetMany(ctx, []string{"only"})
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(HaveKey("only"))

			res, err = store.GetMany(ctx, []string{"missing-only"})
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(BeEmpty())

			// Multi-key SetMany + GetMany (including misses and oversized keys)
			longKey := strings.Repeat("k", 300)
			batch := map[string][]byte{
				"a":     []byte("va"),
				"b":     []byte("vb"),
				longKey: []byte("vlong"),
			}
			Expect(store.SetMany(ctx, batch, 5*time.Second)).NotTo(HaveOccurred())

			res, err = store.GetMany(ctx, []string{"a", "b", "nope", longKey})
			Expect(err).NotTo(HaveOccurred())
			Expect(res).To(HaveLen(3))
			Expect(res["a"].Value).To(Equal([]byte("va")))
			Expect(res["b"].Value).To(Equal([]byte("vb")))
			Expect(res[longKey].Value).To(Equal([]byte("vlong")))

			// Error propagation on single and multi GetMany / SetMany
			dataDM := fakeClient.dmaps["data"]
			dataDM.getErr = errors.New("get fail")
			_, err = store.GetMany(ctx, []string{"a"})
			Expect(err).To(HaveOccurred())
			_, err = store.GetMany(ctx, []string{"a", "b"})
			Expect(err).To(HaveOccurred())
			dataDM.getErr = nil

			dataDM.putErr = errors.New("put fail")
			Expect(store.SetMany(ctx, map[string][]byte{"a": []byte("1")}, 0)).To(HaveOccurred())
			Expect(store.SetMany(ctx, map[string][]byte{"a": []byte("1"), "b": []byte("2")}, 0)).To(HaveOccurred())
			dataDM.putErr = nil
		})

		It("supports GetGeneration and BumpGeneration on isolated metaDMap", func() {
			gen, err := store.GetGeneration(ctx, "ns:gen")
			Expect(err).NotTo(HaveOccurred())
			Expect(gen).To(Equal(uint64(0)))

			gen, err = store.BumpGeneration(ctx, "ns:gen")
			Expect(err).NotTo(HaveOccurred())
			Expect(gen).To(Equal(uint64(1)))

			gen, err = store.GetGeneration(ctx, "ns:gen")
			Expect(err).NotTo(HaveOccurred())
			Expect(gen).To(Equal(uint64(1)))

			metaDM := fakeClient.dmaps["meta"]
			metaDM.rawResps["bad-int"] = &fakeGetResp{intErr: errors.New("not int")}
			_, err = store.GetGeneration(ctx, "bad-int")
			Expect(err).To(HaveOccurred())

			metaDM.rawResps["neg-int"] = &fakeGetResp{intVal: -5}
			_, err = store.GetGeneration(ctx, "neg-int")
			Expect(err).To(HaveOccurred())

			metaDM.getErr = errors.New("meta get fail")
			_, err = store.GetGeneration(ctx, "ns:gen")
			Expect(err).To(HaveOccurred())
			metaDM.getErr = nil

			metaDM.incrErr = errors.New("incr fail")
			_, err = store.BumpGeneration(ctx, "ns:gen")
			Expect(err).To(HaveOccurred())
			metaDM.incrErr = nil
		})

		It("closes pubsub, dataDMap, distinct metaDMap, client, and embedded node cleanly", func() {
			shutCalled := false
			store.embedded = &olricEmbeddedNode{
				shutdown: func(_ context.Context) error {
					shutCalled = true
					return errors.New("shutdown err")
				},
			}
			store.closeTimeout = 0
			store.shutdownTimeout = 0

			err := store.Close()
			Expect(err).To(HaveOccurred())
			Expect(shutCalled).To(BeTrue())
			Expect(fakeClient.closed).To(BeTrue())
			Expect(fakeClient.dmaps["data"].closed).To(BeTrue())
			Expect(fakeClient.dmaps["meta"].closed).To(BeTrue())
		})
	})

	Describe("Constructors, adapters, and embedded lifecycle", func() {
		It("covers thin adapters over real olriclib interfaces without poisoning Olric global checkpoints", func() {
			// Exercise default openClusterClient error path (no sockets opened for nil addrs).
			_, err := openClusterClient(nil)
			Expect(err).To(HaveOccurred())

			// Exercise default newEmbeddedNode error path (olriclib.New(nil) fails before server.New/checkpoint.Add).
			_, err = newEmbeddedNode(nil)
			Expect(err).To(HaveOccurred())

			// Exercise newEmbeddedNode success + wrapEmbeddedNode + newEmbeddedClient without creating a real unstarted Server.
			origCreate := createEmbeddedDB
			defer func() { createEmbeddedDB = origCreate }()
			createEmbeddedDB = func(_ *olricconfig.Config) (*olriclib.Olric, error) {
				return &olriclib.Olric{}, nil
			}
			embCfg := olricconfig.New(envLocal)
			embCfg.BindAddr = "127.0.0.1"
			node, err := newEmbeddedNode(embCfg)
			Expect(err).NotTo(HaveOccurred())
			Expect(node.localAddr).To(Equal("127.0.0.1:" + strconv.Itoa(olricconfig.DefaultPort)))
			Expect(node.newEmbeddedClient()).NotTo(BeNil())

			// Exercise clientAdapter and dmapAdapter directly via stubExternalClient/stubExternalDMap.
			stubDM := &stubExternalDMap{}
			stubCl := &stubExternalClient{dm: stubDM}
			ca := clientAdapter{client: stubCl}

			dm, err := ca.NewDMap("d1")
			Expect(err).NotTo(HaveOccurred())
			Expect(dm.Put(ctx, "k", []byte("v"))).NotTo(HaveOccurred())
			_, err = dm.Get(ctx, "k")
			Expect(err).NotTo(HaveOccurred())
			stubDM.getErr = errors.New("gerr")
			_, err = dm.Get(ctx, "k")
			Expect(err).To(HaveOccurred())
			_, err = dm.Delete(ctx, "k")
			Expect(err).NotTo(HaveOccurred())
			_, err = dm.Incr(ctx, "c", 1)
			Expect(err).NotTo(HaveOccurred())
			Expect(dm.Close(ctx)).NotTo(HaveOccurred())

			stubCl.dmapErr = errors.New("dm err")
			_, err = ca.NewDMap("d1")
			Expect(err).To(HaveOccurred())
			stubCl.dmapErr = nil

			_, err = ca.NewPubSub()
			Expect(err).NotTo(HaveOccurred())
			stubCl.psErr = errors.New("ps err")
			_, err = ca.NewPubSub()
			Expect(err).To(HaveOccurred())
			Expect(ca.Close(ctx)).NotTo(HaveOccurred())
		})

		It("handles NewStoreWithClient, NewClusterStore, and DMap init error cleanup", func() {
			_, err := NewStoreWithClient("", nil, "", "")
			Expect(err).To(HaveOccurred())

			stubCl := &stubExternalClient{}
			s, err := NewStoreWithClient("", stubCl, "", "")
			Expect(err).NotTo(HaveOccurred())
			Expect(s.Name()).To(Equal("olric:primary"))
			Expect(s.Close()).NotTo(HaveOccurred())

			// Data DMap init error and Meta DMap init error
			fc := newFakeInternalClient(nowFn)
			fc.dmapErrs["bad-data"] = errors.New("data fail")
			_, err = newStoreFromInternalClient("olric:x", fc, nil, "bad-data", "", "", time.Second)
			Expect(err).To(HaveOccurred())

			fc = newFakeInternalClient(nowFn)
			fc.dmapErrs["bad-meta"] = errors.New("meta fail")
			_, err = newStoreFromInternalClient("olric:x", fc, nil, "good-data", "bad-meta", "", time.Second)
			Expect(err).To(HaveOccurred())
			Expect(fc.dmaps["good-data"].closed).To(BeTrue())

			// NewClusterStore with stubbed openClusterClient
			origOpen := openClusterClient
			defer func() { openClusterClient = origOpen }()

			openClusterClient = func(_ []string, _ ...olriclib.ClusterClientOption) (olriclib.Client, error) {
				return nil, errors.New("dial fail")
			}
			_, err = NewClusterStore("", nil, "", "")
			Expect(err).To(HaveOccurred())

			openClusterClient = func(_ []string, _ ...olriclib.ClusterClientOption) (olriclib.Client, error) {
				return &stubExternalClient{dmapErr: errors.New("dmap fail")}, nil
			}
			_, err = NewClusterStore("c1", []string{"127.0.0.1:3320"}, "d", "")
			Expect(err).To(HaveOccurred())

			openClusterClient = func(_ []string, _ ...olriclib.ClusterClientOption) (olriclib.Client, error) {
				return &stubExternalClient{}, nil
			}
			cs, err := NewClusterStore("c1", []string{"127.0.0.1:3320"}, "d", "")
			Expect(err).NotTo(HaveOccurred())
			Expect(cs.Name()).To(Equal("olric:c1"))
			Expect(cs.Close()).NotTo(HaveOccurred())
		})

		It("handles NewEmbeddedStore startup success, Started callback chaining, errors, and timeout", func() {
			origNewNode := newEmbeddedNode
			defer func() { newEmbeddedNode = origNewNode }()

			// 1. newEmbeddedNode error
			newEmbeddedNode = func(_ *olricconfig.Config) (*olricEmbeddedNode, error) {
				return nil, errors.New("node init fail")
			}
			_, err := NewEmbeddedStore("", nil, "", "", 0, 0)
			Expect(err).To(HaveOccurred())

			// 2. Start returns error before Started
			shutCount := 0
			newEmbeddedNode = func(_ *olricconfig.Config) (*olricEmbeddedNode, error) {
				return &olricEmbeddedNode{
					start: func() error { return errors.New("bind failed") },
					shutdown: func(_ context.Context) error {
						shutCount++
						return nil
					},
				}, nil
			}
			_, err = NewEmbeddedStore("e1", olricconfig.New(envLocal), "", "", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(shutCount).To(Equal(1))

			// 3. Start returns nil before Started
			newEmbeddedNode = func(_ *olricconfig.Config) (*olricEmbeddedNode, error) {
				return &olricEmbeddedNode{
					start:    func() error { return nil },
					shutdown: func(_ context.Context) error { return nil },
				}, nil
			}
			_, err = NewEmbeddedStore("e2", olricconfig.New(envLocal), "", "", time.Second, time.Second)
			Expect(err).To(HaveOccurred())

			// 4. Start times out waiting for Started (stuck start -> waitTimer expires -> shutdown unblocks)
			unblock := make(chan struct{})
			newEmbeddedNode = func(_ *olricconfig.Config) (*olricEmbeddedNode, error) {
				return &olricEmbeddedNode{
					start: func() error {
						<-unblock
						return nil
					},
					shutdown: func(_ context.Context) error {
						select {
						case <-unblock:
						default:
							close(unblock)
						}
						return nil
					},
				}, nil
			}
			_, err = NewEmbeddedStore("e3", olricconfig.New(envLocal), "", "", 10*time.Millisecond, 20*time.Millisecond)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("timed out"))

			// 4b. Delayed startup fires Started after timeout -> cleanup waits for Started, shuts down, and awaits exit.
			delayedDone := make(chan struct{})
			delayedShutCalled := false
			timeoutHookCalled := false
			hookFired := make(chan struct{})
			origOnTimeout := onStartTimeout
			onStartTimeout = func() {
				timeoutHookCalled = true
				close(hookFired)
			}
			defer func() { onStartTimeout = origOnTimeout }()

			newEmbeddedNode = func(c *olricconfig.Config) (*olricEmbeddedNode, error) {
				return &olricEmbeddedNode{
					start: func() error {
						<-hookFired
						c.Started()
						<-delayedDone
						return nil
					},
					shutdown: func(_ context.Context) error {
						delayedShutCalled = true
						select {
						case <-delayedDone:
						default:
							close(delayedDone)
						}
						return nil
					},
				}, nil
			}
			_, err = NewEmbeddedStore("e3b", olricconfig.New(envLocal), "", "", 5*time.Millisecond, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring("timed out"))
			Expect(delayedShutCalled).To(BeTrue())
			Expect(timeoutHookCalled).To(BeTrue())
			onStartTimeout = nil

			// 4c. Validate embedded DMap config rejections (positive & negative TTL/MaxIdleDuration, meta expiry/eviction) and Custom override acceptance.
			Expect(effectiveDMapConfig(nil, "any")).To(Equal(olricconfig.DMap{}))

			dataTTLCfg := olricconfig.New(envLocal)
			dataTTLCfg.DMaps.TTLDuration = time.Minute
			_, err = NewEmbeddedStore("e-ttl", dataTTLCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			negDataTTLCfg := olricconfig.New(envLocal)
			negDataTTLCfg.DMaps.TTLDuration = -time.Second
			_, err = NewEmbeddedStore("e-neg-ttl", negDataTTLCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			dataIdleCfg := olricconfig.New(envLocal)
			dataIdleCfg.DMaps.MaxIdleDuration = time.Minute
			_, err = NewEmbeddedStore("e-data-idle", dataIdleCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			negDataIdleCfg := olricconfig.New(envLocal)
			negDataIdleCfg.DMaps.Custom = map[string]olricconfig.DMap{
				"data": {MaxIdleDuration: -time.Second},
			}
			_, err = NewEmbeddedStore("e-neg-data-idle", negDataIdleCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			metaIdleCfg := olricconfig.New(envLocal)
			metaIdleCfg.DMaps.Custom = map[string]olricconfig.DMap{
				"meta": {MaxIdleDuration: time.Minute},
			}
			_, err = NewEmbeddedStore("e-meta-idle", metaIdleCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			negMetaTTLCfg := olricconfig.New(envLocal)
			negMetaTTLCfg.DMaps.Custom = map[string]olricconfig.DMap{
				"meta": {TTLDuration: -time.Second},
			}
			_, err = NewEmbeddedStore("e-neg-meta-ttl", negMetaTTLCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			negMetaIdleCfg := olricconfig.New(envLocal)
			negMetaIdleCfg.DMaps.Custom = map[string]olricconfig.DMap{
				"meta": {MaxIdleDuration: -time.Second},
			}
			_, err = NewEmbeddedStore("e-neg-meta-idle", negMetaIdleCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			metaEvictCfg := olricconfig.New(envLocal)
			metaEvictCfg.DMaps.EvictionPolicy = olricconfig.LRUEviction
			metaEvictCfg.DMaps.MaxKeys = 100
			_, err = NewEmbeddedStore("e-evict", metaEvictCfg, "data", "meta", time.Second, time.Second)
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(CacheConfigErrorName))

			// Custom override on metaDmap disabling eviction passes validation even with global LRU + MaxKeys!
			isoCfg := olricconfig.New(envLocal)
			isoCfg.DMaps.EvictionPolicy = olricconfig.LRUEviction
			isoCfg.DMaps.MaxKeys = 100
			isoCfg.DMaps.Custom = map[string]olricconfig.DMap{
				"meta": {EvictionPolicy: "NONE"},
			}
			Expect(validateEmbeddedDMapConfig(isoCfg, "data", "meta", "olric:iso")).NotTo(HaveOccurred())

			// 4d. Cover remaining cleanupTimedOutStart & waitForStartExit branches (timeout<=0, startErrCh, timer.C).
			earlyErrCh := make(chan error, 1)
			earlyErrCh <- errors.New("early exit")
			earlyShut := false
			cleanupTimedOutStart(&olricEmbeddedNode{
				shutdown: func(_ context.Context) error {
					earlyShut = true
					return nil
				},
			}, make(chan struct{}), earlyErrCh, 0)
			Expect(earlyShut).To(BeTrue())

			waitForStartExit(make(chan error), 5*time.Millisecond)

			// 5. Started fires, DMap init fails -> cleans up node
			newEmbeddedNode = func(cfg *olricconfig.Config) (*olricEmbeddedNode, error) {
				fc := newFakeInternalClient(nowFn)
				fc.dmapErrs["fail-dm"] = errors.New("dm boom")
				done := make(chan struct{})
				return &olricEmbeddedNode{
					start: func() error {
						cfg.Started()
						<-done
						return nil
					},
					shutdown: func(_ context.Context) error {
						close(done)
						return nil
					},
					newEmbeddedClient: func() olricClient { return fc },
					localAddr:         "127.0.0.1:3320",
				}, nil
			}
			_, err = NewEmbeddedStore("e4", olricconfig.New(envLocal), "fail-dm", "", time.Second, time.Second)
			Expect(err).To(HaveOccurred())

			// 6. Full success with chained prevStarted callback
			prevCalled := false
			cfg := olricconfig.New(envLocal)
			cfg.Started = func() { prevCalled = true }
			newEmbeddedNode = func(c *olricconfig.Config) (*olricEmbeddedNode, error) {
				fc := newFakeInternalClient(nowFn)
				done := make(chan struct{})
				return &olricEmbeddedNode{
					start: func() error {
						c.Started()
						<-done
						return nil
					},
					shutdown: func(_ context.Context) error {
						close(done)
						return nil
					},
					newEmbeddedClient: func() olricClient { return fc },
					localAddr:         "127.0.0.1:3320",
				}, nil
			}
			es, err := NewEmbeddedStore("e5", cfg, "my-dmap", "", time.Second, time.Second)
			Expect(err).NotTo(HaveOccurred())
			Expect(prevCalled).To(BeTrue())
			Expect(es.Name()).To(Equal("olric:e5"))
			Expect(es.Close()).NotTo(HaveOccurred())
		})

		It("covers shutdownNode zero-timeout default", func() {
			called := false
			shutdownNode(&olricEmbeddedNode{
				shutdown: func(_ context.Context) error {
					called = true
					return nil
				},
			}, 0)
			Expect(called).To(BeTrue())
		})
	})

	Describe("Native Pub/Sub (messaging.PubSub)", func() {
		var (
			fc *fakeInternalClient
			ps *olricPubSub
		)

		BeforeEach(func() {
			fc = newFakeInternalClient(nowFn)
			ps = newOlricPubSub("olric:test", fc)
			ps.subscribeFn = fc.ps.openFakeSub
		})

		It("covers default openSubscription path when subscribeFn is nil", func() {
			rawPS := newOlricPubSub("olric:raw", fc)
			canceledCtx, cancel := context.WithCancel(ctx)
			cancel()
			_, err := rawPS.Subscribe(canceledCtx, "inv:raw", func(_ context.Context, _ *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())
			Expect(err.Name()).To(Equal(messaging.MessagingSubscribeErrorName))
		})

		It("publishes, batches, subscribes, receives messages, and handles self-close inside handler", func() {
			received := make(chan []byte, 4)
			sub, err := ps.Subscribe(ctx, "inv:topic", func(_ context.Context, msg *messaging.Message) Error {
				received <- msg.Payload
				return nil
			}, messaging.WithBroadcast())
			Expect(err).NotTo(HaveOccurred())
			Expect(sub.Topic()).To(Equal("inv:topic"))

			// Publish with nil ctx and normal ctx
			//nolint:staticcheck // Intentionally testing nil-context normalization
			Expect(ps.Publish(nil, "inv:topic", messaging.NewMessage("", []byte("m1")))).NotTo(HaveOccurred())
			//nolint:staticcheck // Intentionally testing nil-context normalization
			Expect(ps.PublishBatch(nil, "inv:topic", []*messaging.Message{
				messaging.NewMessage("", []byte("m2")),
				messaging.NewMessage("", []byte("m3")),
			})).NotTo(HaveOccurred())
			Expect(ps.PublishBatch(ctx, "inv:topic", nil)).NotTo(HaveOccurred())

			Eventually(received, time.Second).Should(Receive(Equal([]byte("m1"))))
			Eventually(received, time.Second).Should(Receive(Equal([]byte("m2"))))
			Eventually(received, time.Second).Should(Receive(Equal([]byte("m3"))))

			// Close from inside handler must not deadlock.
			var selfSub messaging.Subscription
			handlerDone := make(chan struct{})
			selfSub, err = ps.Subscribe(ctx, "inv:self", func(_ context.Context, _ *messaging.Message) Error {
				Expect(selfSub.Close()).NotTo(HaveOccurred())
				close(handlerDone)
				return nil
			}, messaging.WithBroadcast())
			Expect(err).NotTo(HaveOccurred())
			Expect(ps.Publish(ctx, "inv:self", messaging.NewMessage("", []byte("bye")))).NotTo(HaveOccurred())
			Eventually(handlerDone, time.Second).Should(BeClosed())
			Eventually(selfSub.(*olricSubscription).done, time.Second).Should(BeClosed())

			// External channel close exits delivery goroutine cleanly.
			//nolint:staticcheck // Intentionally testing nil-context normalization
			extSub, err := ps.Subscribe(nil, "inv:ext", func(_ context.Context, _ *messaging.Message) Error { return nil })
			Expect(err).NotTo(HaveOccurred())
			osub := extSub.(*olricSubscription)
			Expect(osub.conn.Close()).NotTo(HaveOccurred())
			Eventually(osub.done, time.Second).Should(BeClosed())

			// Close pubsub closes remaining subs and propagates first close error.
			sub2, err := ps.Subscribe(ctx, "inv:cerr", func(_ context.Context, _ *messaging.Message) Error { return nil })
			Expect(err).NotTo(HaveOccurred())
			sub2.(*olricSubscription).conn.(*fakeSubConn).closeErr = errors.New("sub close fail")

			Expect(ps.Close()).To(HaveOccurred())
			Expect(ps.Close()).NotTo(HaveOccurred()) // idempotent
			Expect(sub.Close()).NotTo(HaveOccurred())
		})

		It("validates arguments, rejects consumer groups, and handles errors and concurrent close", func() {
			Expect(ps.Publish(ctx, "  ", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
			Expect(ps.Publish(ctx, "t", nil)).To(HaveOccurred())

			Expect(ps.PublishBatch(ctx, "", nil)).To(HaveOccurred())
			Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{nil})).To(HaveOccurred())

			_, err := ps.Subscribe(ctx, "", func(context.Context, *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())
			_, err = ps.Subscribe(ctx, "t", nil)
			Expect(err).To(HaveOccurred())
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil }, messaging.WithConsumerGroup("cg"))
			Expect(err).To(HaveOccurred())
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil }, messaging.WithBroadcast(), messaging.WithConsumerGroup("cg"))
			Expect(err).To(HaveOccurred())

			// NewPubSub failure
			fc.psErr = errors.New("no node")
			Expect(ps.Publish(ctx, "t", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
			Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{messaging.NewMessage("", []byte("x"))})).To(HaveOccurred())
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())
			fc.psErr = nil

			// Publish error
			fc.ps.pubErr = errors.New("pub fail")
			Expect(ps.Publish(ctx, "t", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
			Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{messaging.NewMessage("", []byte("x"))})).To(HaveOccurred())
			fc.ps.pubErr = nil

			// Receive confirmation failure
			fc.ps.nextSub = func(_ string) *fakeSubConn {
				c := newFakeSubConn()
				c.receiveErr = errors.New("ack fail")
				return c
			}
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())

			// Concurrent Close during Subscribe Receive
			fc.ps.nextSub = func(_ string) *fakeSubConn {
				c := newFakeSubConn()
				c.receiveFn = func(_ context.Context) (any, error) {
					Expect(ps.Close()).NotTo(HaveOccurred())
					return &goredis.Subscription{Kind: "subscribe", Count: 1}, nil
				}
				return c
			}
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())

			// Calls after Close fail with MessagingClosedError
			Expect(ps.Publish(ctx, "t", messaging.NewMessage("", []byte("x")))).To(HaveOccurred())
			Expect(ps.PublishBatch(ctx, "t", []*messaging.Message{messaging.NewMessage("", []byte("x"))})).To(HaveOccurred())
			_, err = ps.Subscribe(ctx, "t", func(context.Context, *messaging.Message) Error { return nil })
			Expect(err).To(HaveOccurred())
		})
	})

	Describe("Rays AutoConfig and L2StoreEngine", func() {
		It("registers the qualified olric engine and wires client/embedded overrides and TLS", func() {
			origOpen := openClusterClient
			origNewNode := newEmbeddedNode
			defer func() {
				openClusterClient = origOpen
				newEmbeddedNode = origNewNode
			}()

			openClusterClient = func(_ []string, _ ...olriclib.ClusterClientOption) (olriclib.Client, error) {
				return &stubExternalClient{}, nil
			}
			newEmbeddedNode = func(c *olricconfig.Config) (*olricEmbeddedNode, error) {
				fc := newFakeInternalClient(nowFn)
				done := make(chan struct{})
				return &olricEmbeddedNode{
					start: func() error {
						c.Started()
						<-done
						return nil
					},
					shutdown: func(_ context.Context) error {
						close(done)
						return nil
					},
					newEmbeddedClient: func() olricClient { return fc },
					localAddr:         "127.0.0.1:3320",
				}, nil
			}

			override := &testOlricOverride{}
			embOverride := &testOlricEmbeddedOverride{}
			tlsProv := &testOlricTLSProvider{tlsCfg: &tls.Config{MinVersion: tls.VersionTLS12}}

			GetContainer().EnableScanning()
			AddBeamFor(override)
			AddBeamFor(embOverride)
			AddBeamFor(tlsProv)
			Expect(GetContainer().LoadConfigAt(map[string]any{
				"olric": map[string]any{
					"primary": map[string]any{
						"mode": "client",
						"host": "127.0.0.1",
						"port": 3320,
						"dmap": "users",
					},
					"emb": map[string]any{
						"mode":        "embedded",
						"environment": "local",
						"dmap":        "emb-users",
					},
				},
			}, "rays.cache.l2")).NotTo(HaveOccurred())
			Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

			eng := GetBeamDefaultInstance[L2StoreEngine]()
			Expect(eng).NotTo(BeNil())

			// Client mode (empty instance defaults to "primary")
			s1, err := eng.Store("")
			Expect(err).NotTo(HaveOccurred())
			Expect(s1.Name()).To(Equal("olric:primary"))
			Expect(override.called).To(BeTrue())
			Expect(override.instance).To(Equal("primary"))
			Expect(tlsProv.called).To(BeTrue())
			Expect(s1.Close()).NotTo(HaveOccurred())

			// Embedded mode
			s2, err := eng.Store("emb")
			Expect(err).NotTo(HaveOccurred())
			Expect(s2.Name()).To(Equal("olric:emb"))
			Expect(embOverride.called).To(BeTrue())
			Expect(embOverride.instance).To(Equal("emb"))
			Expect(s2.Close()).NotTo(HaveOccurred())

			// Direct engine validation failure (invalid mode & invalid configFile error in embedded mode)
			badEng := &olricStoreEngine{
				props: &OlricConfigurationProperties{
					olric: map[string]olricInstanceConfig{
						"badmode": {mode: "invalid"},
						"badfile": {mode: ModeEmbedded, configFile: "/nonexistent/olric.yaml"},
					},
				},
			}
			_, err = badEng.Store("badmode")
			Expect(err).To(HaveOccurred())
			_, err = badEng.Store("badfile")
			Expect(err).To(HaveOccurred())
		})

		It("fails container initialization when YAML contains invalid numeric or mode settings", func() {
			GetContainer().EnableScanning()
			Expect(GetContainer().LoadConfigAt(map[string]any{
				"olric": map[string]any{
					"primary": map[string]any{
						"mode": "client",
						"port": -1,
					},
				},
			}, "rays.cache.l2")).NotTo(HaveOccurred())
			Expect(GetContainer().Initialize()).To(HaveOccurred())
		})
	})
})
