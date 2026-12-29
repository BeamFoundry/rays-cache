//go:build integration

package olric

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	olricconfig "github.com/olric-data/olric/config"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

func reserveFreePort(ctx context.Context) int {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	defer func() { Expect(ln.Close()).NotTo(HaveOccurred()) }()
	return ln.Addr().(*net.TCPAddr).Port
}

var _ = Describe("Olric L2 Integration", func() {
	It("round-trips values, TTL, batch ops, oversized keys, generations, and native Pub/Sub in embedded and cluster modes", func() {
		ctx := context.Background()
		addr := os.Getenv("OLRIC_ADDR")
		var embeddedStore *Store

		if addr == "" {
			bindPort := reserveFreePort(ctx)
			mlPort := reserveFreePort(ctx)
			cfg := olricconfig.New("local")
			cfg.BindAddr = "127.0.0.1"
			cfg.BindPort = bindPort
			cfg.MemberlistConfig.BindAddr = "127.0.0.1"
			cfg.MemberlistConfig.BindPort = mlPort
			cfg.MemberlistConfig.AdvertisePort = mlPort
			cfg.LogLevel = "ERROR"

			var err Error
			embeddedStore, err = NewEmbeddedStore(
				"integration-embedded",
				cfg,
				"rays-itest",
				"rays-itest-meta",
				10*time.Second,
				5*time.Second,
			)
			Expect(err).NotTo(HaveOccurred())
			defer func() { Expect(embeddedStore.Close()).NotTo(HaveOccurred()) }()

			addr = net.JoinHostPort("127.0.0.1", strconv.Itoa(bindPort))
		}

		clusterStore, err := NewClusterStore(
			"integration-cluster",
			[]string{addr},
			"rays-itest",
			"rays-itest-meta",
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(clusterStore.Close()).NotTo(HaveOccurred()) }()

		prefix := "rays:cache:itest:" + time.Now().Format(time.RFC3339Nano) + ":"
		key := prefix + "k1"
		longKey := prefix + strings.Repeat("x", 300)

		// Set / Get with TTL via cluster store
		Expect(clusterStore.Set(ctx, key, []byte("hello"), 10*time.Second)).NotTo(HaveOccurred())
		opt, err := clusterStore.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("hello")))
		Expect(entry.HasTTL).To(BeTrue())
		Expect(entry.TTL).To(BeNumerically(">", time.Duration(0)))

		// Oversized key + SetMany / GetMany / Delete
		Expect(clusterStore.SetMany(ctx, map[string][]byte{
			longKey:       []byte("bigkey"),
			prefix + "k2": []byte("v2"),
		}, 10*time.Second)).NotTo(HaveOccurred())

		gotMany, err := clusterStore.GetMany(ctx, []string{key, longKey, prefix + "k2", prefix + "missing"})
		Expect(err).NotTo(HaveOccurred())
		Expect(gotMany).To(HaveLen(3))
		Expect(gotMany[longKey].Value).To(Equal([]byte("bigkey")))

		Expect(clusterStore.Delete(ctx, key, longKey, prefix+"k2")).NotTo(HaveOccurred())
		opt, err = clusterStore.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		Expect(opt.IsPresent()).To(BeFalse())

		// Generation counter round-trip
		genKey := prefix + "gen"
		gen, err := clusterStore.GetGeneration(ctx, genKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(0)))

		gen, err = clusterStore.BumpGeneration(ctx, genKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		gen, err = clusterStore.GetGeneration(ctx, genKey)
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		// Cross-store visibility when embedded node is running in-process
		if embeddedStore != nil {
			embGen, embErr := embeddedStore.GetGeneration(ctx, genKey)
			Expect(embErr).NotTo(HaveOccurred())
			Expect(embGen).To(Equal(uint64(1)))
		}

		// Native Pub/Sub round-trip via rays/pkg/messaging
		topic := prefix + "inv"
		subPS := clusterStore.PubSub()
		pubPS := subPS
		if embeddedStore != nil {
			pubPS = embeddedStore.PubSub()
		}
		got := make(chan string, 1)
		sub, err := subPS.Subscribe(ctx, topic, func(_ context.Context, msg *messaging.Message) Error {
			got <- string(msg.Payload)
			return nil
		}, messaging.WithBroadcast())
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(sub.Close()).NotTo(HaveOccurred()) }()

		Expect(pubPS.Publish(ctx, topic, messaging.NewMessage("", []byte("users")))).NotTo(HaveOccurred())
		Eventually(got, 2*time.Second).Should(Receive(Equal("users")))
	})

	It("releases the listening address when an embedded node finishes starting after startTimeout", func() {
		ctx := context.Background()
		bindPort := reserveFreePort(ctx)
		mlPort := reserveFreePort(ctx)

		// Gate Started until NewEmbeddedStore explicitly observes its timeout via onStartTimeout,
		// so readiness can never beat the timeout regardless of goroutine scheduling.
		allowStarted := make(chan struct{})
		var releaseOnce sync.Once
		release := func() {
			releaseOnce.Do(func() { close(allowStarted) })
		}
		defer release()

		origOnTimeout := onStartTimeout
		onStartTimeout = release
		defer func() { onStartTimeout = origOnTimeout }()

		cfg := olricconfig.New("local")
		cfg.BindAddr = "127.0.0.1"
		cfg.BindPort = bindPort
		cfg.MemberlistConfig.BindAddr = "127.0.0.1"
		cfg.MemberlistConfig.BindPort = mlPort
		cfg.MemberlistConfig.AdvertisePort = mlPort
		cfg.LogLevel = "ERROR"
		cfg.Started = func() {
			<-allowStarted
		}

		store, err := NewEmbeddedStore(
			"integration-timeout",
			cfg,
			"rays-timeout",
			"",
			25*time.Millisecond,
			5*time.Second,
		)
		if store != nil {
			defer func() { Expect(store.Close()).NotTo(HaveOccurred()) }()
		}
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("timed out"))

		// The address must be immediately bindable again once the constructor returns.
		var lc net.ListenConfig
		ln, listenErr := lc.Listen(ctx, "tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(bindPort)))
		Expect(listenErr).NotTo(HaveOccurred())
		Expect(ln.Close()).NotTo(HaveOccurred())
	})

	It("keeps generation metadata intact under data LRU eviction so cleared longer-lived entries stay unreachable", func() {
		ctx := context.Background()
		bindPort := reserveFreePort(ctx)
		mlPort := reserveFreePort(ctx)

		cfg := olricconfig.New("local")
		cfg.BindAddr = "127.0.0.1"
		cfg.BindPort = bindPort
		cfg.MemberlistConfig.BindAddr = "127.0.0.1"
		cfg.MemberlistConfig.BindPort = mlPort
		cfg.MemberlistConfig.AdvertisePort = mlPort
		cfg.LogLevel = "ERROR"
		// Use a single partition so all writes land on the same partition and trigger MaxKeys LRU eviction.
		cfg.PartitionCount = 1
		cfg.DMaps.EvictionPolicy = olricconfig.LRUEviction
		cfg.DMaps.MaxKeys = 2
		cfg.DMaps.Custom = map[string]olricconfig.DMap{
			"rays-iso-meta": {
				MaxIdleDuration: 0,
				TTLDuration:     0,
				MaxKeys:         0,
				MaxInuse:        0,
				EvictionPolicy:  "NONE",
			},
		}

		store, err := NewEmbeddedStore(
			"integration-iso",
			cfg,
			"rays-iso-data",
			"rays-iso-meta",
			10*time.Second,
			5*time.Second,
		)
		Expect(err).NotTo(HaveOccurred())
		defer func() { Expect(store.Close()).NotTo(HaveOccurred()) }()

		// Store a long-lived entry under generation 0, then bump generation (Clear).
		Expect(store.Set(ctx, "ns:g0:k1", []byte("stale"), time.Hour)).NotTo(HaveOccurred())
		gen, err := store.BumpGeneration(ctx, "ns:gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(gen).To(Equal(uint64(1)))

		// Write enough entries to the single partition to force LRU eviction in the data DMap.
		keys := make([]string, 0, 10)
		for i := range 10 {
			k := "ns:g1:k" + strconv.Itoa(i)
			keys = append(keys, k)
			Expect(store.Set(ctx, k, []byte("fresh"), time.Hour)).NotTo(HaveOccurred())
		}

		// Confirm LRU eviction actually evicted at least one data entry.
		presentCount := 0
		for _, k := range keys {
			opt, getErr := store.Get(ctx, k)
			Expect(getErr).NotTo(HaveOccurred())
			if opt.IsPresent() {
				presentCount++
			}
		}
		Expect(presentCount).To(BeNumerically("<", len(keys)))

		// Metadata DMap must retain the bumped generation counter without eviction.
		genAfter, err := store.GetGeneration(ctx, "ns:gen")
		Expect(err).NotTo(HaveOccurred())
		Expect(genAfter).To(Equal(uint64(1)))
	})
})
