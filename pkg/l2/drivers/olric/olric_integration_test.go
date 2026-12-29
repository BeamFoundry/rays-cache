//go:build integration

package olric_test

import (
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	olricconfig "github.com/olric-data/olric/config"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	olricdriver "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric"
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
		var embeddedStore *olricdriver.Store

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
			embeddedStore, err = olricdriver.NewEmbeddedStore(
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

		clusterStore, err := olricdriver.NewClusterStore(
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
})
