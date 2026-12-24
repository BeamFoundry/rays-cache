package codec

import (
	"bytes"
	"compress/gzip"
	"io"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// Resolve returns a [Codec] for codecType wrapped with optional compression.
func Resolve(codecType CodecType, compression CompressionType) (Codec, Error) {
	var base Codec
	switch codecType {
	case CodecTypes.GOB:
		base = GobCodec{}
	case CodecTypes.MSGPACK:
		base = MsgpackCodec{}
	case CodecTypes.CBOR:
		base = CBORCodec{}
	default:
		base = JSONCodec{}
	}

	if compression == CompressionTypes.GZIP {
		return NewGzipCodec(base), nil
	}
	return base, nil
}

// GzipCodec wraps any [Codec] with GZIP payload compression.
type GzipCodec struct {
	inner Codec
}

// NewGzipCodec wraps inner with GZIP compression.
func NewGzipCodec(inner Codec) Codec {
	return &GzipCodec{inner: inner}
}

func (c *GzipCodec) Name() string {
	return c.inner.Name() + "+GZIP"
}

func (c *GzipCodec) Marshal(value any) ([]byte, Error) {
	raw, err := c.inner.Marshal(value)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	//nolint:errcheck // bytes.Buffer.Write never fails
	_, _ = gz.Write(raw)
	//nolint:errcheck // gzip.Writer.Close over bytes.Buffer never fails
	_ = gz.Close()
	return buf.Bytes(), nil
}

func (c *GzipCodec) Unmarshal(data []byte, dest any) Error {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return NewCacheWrappedError(CacheCodecErrorName, err)
	}
	defer func() {
		//nolint:errcheck // Closing read-only gzip reader over in-memory bytes.Reader
		_ = gz.Close()
	}()
	raw, readErr := io.ReadAll(gz)
	if readErr != nil {
		return NewCacheWrappedError(CacheCodecErrorName, readErr)
	}
	return c.inner.Unmarshal(raw, dest)
}
