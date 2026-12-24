package codec

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"reflect"

	"github.com/fxamacker/cbor/v2"
	"github.com/vmihailenco/msgpack/v5"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// JSONCodec implements [Codec] using encoding/json.
type JSONCodec struct{}

func (JSONCodec) Name() string { return CodecTypes.JSON.String() }

func (JSONCodec) Marshal(value any) ([]byte, Error) {
	b, err := json.Marshal(value)
	if err != nil {
		return nil, NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return b, nil
}

func (JSONCodec) Unmarshal(data []byte, dest any) Error {
	if err := json.Unmarshal(data, dest); err != nil {
		return NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return nil
}

// GobCodec implements [Codec] using encoding/gob.
type GobCodec struct{}

func (GobCodec) Name() string { return CodecTypes.GOB.String() }

func (GobCodec) Marshal(value any) ([]byte, Error) {
	if rv := reflect.ValueOf(value); rv.Kind() == reflect.Pointer && rv.IsNil() {
		return nil, NewCacheError(CacheCodecErrorName, "gob cannot encode typed nil pointer")
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(value); err != nil {
		return nil, NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return buf.Bytes(), nil
}

func (GobCodec) Unmarshal(data []byte, dest any) Error {
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(dest); err != nil {
		return NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return nil
}

// MsgpackCodec implements [Codec] using github.com/vmihailenco/msgpack/v5.
type MsgpackCodec struct{}

func (MsgpackCodec) Name() string { return CodecTypes.MSGPACK.String() }

func (MsgpackCodec) Marshal(value any) ([]byte, Error) {
	b, err := msgpack.Marshal(value)
	if err != nil {
		return nil, NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return b, nil
}

func (MsgpackCodec) Unmarshal(data []byte, dest any) Error {
	if err := msgpack.Unmarshal(data, dest); err != nil {
		return NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return nil
}

// CBORCodec implements [Codec] using github.com/fxamacker/cbor/v2.
type CBORCodec struct{}

func (CBORCodec) Name() string { return CodecTypes.CBOR.String() }

func (CBORCodec) Marshal(value any) ([]byte, Error) {
	b, err := cbor.Marshal(value)
	if err != nil {
		return nil, NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return b, nil
}

func (CBORCodec) Unmarshal(data []byte, dest any) Error {
	if err := cbor.Unmarshal(data, dest); err != nil {
		return NewCacheWrappedError(CacheCodecErrorName, err)
	}
	return nil
}
