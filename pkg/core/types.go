package core

import (
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// EvictionPolicyType identifies a built-in or custom L1 cache eviction policy.
type EvictionPolicyType = Enum[EvictionPolicyTypeEnum]

// EvictionPolicyTypeEnum defines the supported eviction policy identifiers.
type EvictionPolicyTypeEnum struct {
	SIEVE,
	FIFO,
	LIFO,
	RANDOM,
	LRU,
	MRU,
	TLRU,
	CLOCK,
	CLOCK_PRO,
	LFU,
	LFUDA,
	SLRU,
	TWO_Q,
	ARC,
	CAR,
	W_TINYLFU,
	S3_FIFO EvictionPolicyType
}

// WriteMode controls how cache writes propagate between L1 and L2.
type WriteMode = Enum[WriteModeEnum]

// WriteModeEnum defines the supported L1/L2 write propagation modes.
type WriteModeEnum struct {
	WRITE_THROUGH,
	WRITE_AROUND,
	WRITE_BEHIND WriteMode
}

// FailMode controls how L2 backend failures are handled.
type FailMode = Enum[FailModeEnum]

// FailModeEnum defines the supported L2 failure degradation modes.
type FailModeEnum struct {
	FAIL_OPEN,
	FAIL_CLOSED FailMode
}

// CloneMode controls whether L1 values are cloned on read/write for isolation.
type CloneMode = Enum[CloneModeEnum]

// CloneModeEnum defines the supported L1 value isolation modes.
type CloneModeEnum struct {
	NONE,
	AUTO,
	DEEP_COPY,
	CODEC CloneMode
}

// SaveMode controls how repository Save/SaveAll operations synchronize the entity cache.
type SaveMode = Enum[SaveModeEnum]

// SaveModeEnum defines the supported repository entity-cache save synchronization modes.
type SaveModeEnum struct {
	AUTO,
	UPDATE,
	INVALIDATE SaveMode
}

// CodecType identifies the serialization codec used for L2 storage and codec cloning.
type CodecType = Enum[CodecTypeEnum]

// CodecTypeEnum defines the built-in serialization codecs.
type CodecTypeEnum struct {
	JSON,
	GOB,
	MSGPACK,
	CBOR CodecType
}

// CompressionType identifies optional payload compression for L2 storage.
type CompressionType = Enum[CompressionTypeEnum]

// CompressionTypeEnum defines the built-in payload compression algorithms.
type CompressionTypeEnum struct {
	NONE,
	GZIP CompressionType
}

// CacheTier identifies which tier served or triggered a cache event.
type CacheTier = Enum[CacheTierEnum]

// CacheTierEnum defines the cache tiers.
type CacheTierEnum struct {
	L1,
	L2,
	LOADER CacheTier
}

// InvalidationAction identifies the operation carried by an [InvalidationEvent].
type InvalidationAction = Enum[InvalidationActionEnum]

// InvalidationActionEnum defines the supported remote invalidation actions.
type InvalidationActionEnum struct {
	DELETE,
	CLEAR InvalidationAction
}

// InvalidationReason explains why a local cache entry was invalidated or evicted.
type InvalidationReason = Enum[InvalidationReasonEnum]

// InvalidationReasonEnum defines the causes of local cache invalidations.
type InvalidationReasonEnum struct {
	WRITE,
	DELETE,
	CLEAR,
	EVICTION,
	EXPIRED InvalidationReason
}

// InvalidationMode controls which cross-instance invalidation transport a cache uses.
type InvalidationMode = Enum[InvalidationModeEnum]

// InvalidationModeEnum defines the supported cross-instance invalidation transport modes.
type InvalidationModeEnum struct {
	AUTO,
	NATIVE,
	MESSAGING,
	NONE InvalidationMode
}

const (
	// CacheErrorName is the default error name for general cache errors.
	CacheErrorName = "CacheError"
	// CacheConfigErrorName is used for invalid cache configuration errors.
	CacheConfigErrorName = "CacheConfigurationError"
	// CacheCodecErrorName is used for serialization/deserialization errors.
	CacheCodecErrorName = "CacheCodecError"
	// CacheL2ErrorName is used for L2 backend operation errors.
	CacheL2ErrorName = "CacheL2Error"
	// CacheClosedErrorName is used when operating on a closed cache or manager.
	CacheClosedErrorName = "CacheClosedError"
	// CacheTagErrorName is used when parsing invalid @:"Cache{...}" struct tags.
	CacheTagErrorName = "CacheTagError"
)

var (
	// EvictionPolicies provides initialized [EvictionPolicyType] values.
	EvictionPolicies = EvictionPolicyType{}.New()
	// WriteModes provides initialized [WriteMode] values.
	WriteModes = WriteMode{}.New()
	// FailModes provides initialized [FailMode] values.
	FailModes = FailMode{}.New()
	// CloneModes provides initialized [CloneMode] values.
	CloneModes = CloneMode{}.New()
	// SaveModes provides initialized [SaveMode] values.
	SaveModes = SaveMode{}.New()
	// CodecTypes provides initialized [CodecType] values.
	CodecTypes = CodecType{}.New()
	// CompressionTypes provides initialized [CompressionType] values.
	CompressionTypes = CompressionType{}.New()
	// CacheTiers provides initialized [CacheTier] values.
	CacheTiers = CacheTier{}.New()
	// InvalidationActions provides initialized [InvalidationAction] values.
	InvalidationActions = InvalidationAction{}.New()
	// InvalidationReasons provides initialized [InvalidationReason] values.
	InvalidationReasons = InvalidationReason{}.New()
	// InvalidationModes provides initialized [InvalidationMode] values.
	InvalidationModes = InvalidationMode{}.New()
)

// NewCacheError creates a structured Rays [Error] with the given cache error name.
func NewCacheError(name, message string, args ...any) Error {
	if name == "" {
		name = CacheErrorName
	}
	return NewError(name, message, args...)
}

// NewCacheWrappedError wraps an existing error as a structured Rays [Error].
func NewCacheWrappedError(name string, err error, args ...any) Error {
	if err == nil {
		return nil
	}
	if name == "" {
		name = CacheErrorName
	}
	return NewWrappedError(name, err, args...)
}
