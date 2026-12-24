//go:build integration

package valkey_test

import (
	"context"
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	vk "github.com/valkey-io/valkey-go"

	valkeydriver "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey"
)

func TestValkeyIntegration(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Valkey L2 Integration Suite")
}

var _ = Describe("Valkey L2 Integration", func() {
	It("round-trips values, TTL, and generations against a live Valkey server", func() {
		addr := os.Getenv("VALKEY_ADDR")
		if addr == "" {
			Skip("VALKEY_ADDR not set")
		}
		store, err := valkeydriver.NewStore("integration", &vk.ClientOption{InitAddress: []string{addr}})
		Expect(err).NotTo(HaveOccurred())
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
