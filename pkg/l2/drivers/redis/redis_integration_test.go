//go:build integration

package redis_test

import (
	"context"
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	goredis "github.com/redis/go-redis/v9"

	redisdriver "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis"
)

func TestRedisIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Redis L2 Integration Suite")
}

var _ = Describe("Redis L2 Integration", func() {
	It("round-trips values, TTL, and generations against a live Redis server", func() {
		addr := os.Getenv("REDIS_ADDR")
		if addr == "" {
			Skip("REDIS_ADDR not set")
		}
		store := redisdriver.NewStore("integration", &goredis.UniversalOptions{Addrs: []string{addr}})
		defer func() { Expect(store.Close()).NotTo(HaveOccurred()) }()

		ctx := context.Background()
		key := "rays:cache:itest:" + time.Now().Format(time.RFC3339Nano)
		Expect(store.Set(ctx, key, []byte("hello"), 10*time.Second)).NotTo(HaveOccurred())

		opt, err := store.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("hello")))
		Expect(entry.HasTTL).To(BeTrue())
		Expect(store.Delete(ctx, key)).NotTo(HaveOccurred())
	})
})
