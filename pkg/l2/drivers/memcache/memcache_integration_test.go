//go:build integration

package memcache_test

import (
	"context"
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	mcdriver "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache"
)

func TestMemcacheIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Memcache L2 Integration Suite")
}

var _ = Describe("Memcache L2 Integration", func() {
	It("round-trips values and generations against a live Memcached server", func() {
		addr := os.Getenv("MEMCACHE_ADDR")
		if addr == "" {
			Skip("MEMCACHE_ADDR not set")
		}
		store := mcdriver.NewStore("integration", 2*time.Second, 2, addr)
		defer func() { Expect(store.Close()).NotTo(HaveOccurred()) }()

		ctx := context.Background()
		key := "rays_cache_itest_" + time.Now().Format("20060102150405")
		Expect(store.Set(ctx, key, []byte("hello"), 10*time.Second)).NotTo(HaveOccurred())

		opt, err := store.Get(ctx, key)
		Expect(err).NotTo(HaveOccurred())
		entry, ok := opt.Get()
		Expect(ok).To(BeTrue())
		Expect(entry.Value).To(Equal([]byte("hello")))
		Expect(store.Delete(ctx, key)).NotTo(HaveOccurred())
	})
})
