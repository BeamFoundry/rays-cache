package rays_cache_test

import (
	"context"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	_ "github.com/BeamFoundry/rays-cache"
	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/testing"
)

func TestRaysCache(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Rays Cache Root Suite")
}

var _ = Describe("rays_cache root package", func() {
	It("auto-configures CacheManager when blank-imported", func() {
		GetContainer().EnableScanning()
		Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

		mgr := GetBeamDefaultInstance[CacheManager]()
		Expect(mgr).NotTo(BeNil())

		c, err := cache.GetCache[string, string](mgr, "smoke")
		Expect(err).NotTo(HaveOccurred())
		Expect(c.Set(context.Background(), "k1", "v1")).NotTo(HaveOccurred())

		got, err := c.Get(context.Background(), "k1")
		Expect(err).NotTo(HaveOccurred())
		Expect(got.IsPresent()).To(BeTrue())
		Expect(got.OrElse("")).To(Equal("v1"))

		Expect(GetContainer().Shutdown()).NotTo(HaveOccurred())
	})
})
