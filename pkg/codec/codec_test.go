package codec_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/BeamFoundry/rays-cache/pkg/codec"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
)

func TestCodec(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Codec Suite")
}

type samplePayload struct {
	Name string
	Tags []string
	Age  int
}

var _ = Describe("Codecs and Compression", func() {
	It("round-trips all 4 codecs with and without GZIP", func() {
		in := samplePayload{Name: "Alice", Age: 31, Tags: []string{"go", "rays"}}
		for _, ct := range []CodecType{
			CodecTypes.JSON,
			CodecTypes.GOB,
			CodecTypes.MSGPACK,
			CodecTypes.CBOR,
		} {
			for _, comp := range []CompressionType{
				CompressionTypes.NONE,
				CompressionTypes.GZIP,
			} {
				c, err := codec.Resolve(ct, comp)
				Expect(err).NotTo(HaveOccurred())
				Expect(c.Name()).NotTo(BeEmpty())

				raw, err := c.Marshal(in)
				Expect(err).NotTo(HaveOccurred())

				var out samplePayload
				Expect(c.Unmarshal(raw, &out)).NotTo(HaveOccurred())
				Expect(out).To(Equal(in))
			}
		}
	})

	It("returns errors on bad inputs and corrupt payloads", func() {
		// Default zero values resolve cleanly to JSON + NONE
		var defaultCodec CodecType
		var defaultComp CompressionType
		resolved, err := codec.Resolve(defaultCodec, defaultComp)
		Expect(err).NotTo(HaveOccurred())
		Expect(resolved.Name()).To(Equal("JSON"))

		// Marshal errors (channels cannot be serialized)
		ch := make(chan int)
		for _, c := range []Codec{
			codec.JSONCodec{},
			codec.GobCodec{},
			codec.MsgpackCodec{},
			codec.CBORCodec{},
			codec.NewGzipCodec(codec.JSONCodec{}),
		} {
			_, mErr := c.Marshal(ch)
			Expect(mErr).To(HaveOccurred())

			var dest samplePayload
			Expect(c.Unmarshal([]byte("not-valid-data-\xff\xfe"), &dest)).To(HaveOccurred())
		}

		// Typed nil pointer rejected by GobCodec without panicking
		var nilPtr *samplePayload
		_, err = (codec.GobCodec{}).Marshal(nilPtr)
		Expect(err).To(HaveOccurred())
		Expect(err.Name()).To(Equal(CacheCodecErrorName))

		// Valid gzip header with truncated/corrupt body hits io.ReadAll error
		gz := codec.NewGzipCodec(codec.JSONCodec{})
		validCompressed, err := gz.Marshal(samplePayload{Name: "truncate"})
		Expect(err).NotTo(HaveOccurred())
		var dest samplePayload
		Expect(gz.Unmarshal(validCompressed[:len(validCompressed)-4], &dest)).To(HaveOccurred())
	})
})
