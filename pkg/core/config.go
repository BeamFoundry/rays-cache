package core

import (
	"math"
	"time"

	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	defaultMaxEntries         = 10000
	defaultShards             = 1
	defaultTTL                = 5 * time.Minute
	defaultJanitorInterval    = 1 * time.Minute
	defaultNegativeTTL        = 30 * time.Second
	defaultL2TTL              = 15 * time.Minute
	defaultGenRefreshTTL      = 2 * time.Second
	defaultWBBufferSize       = 1024
	defaultWBBatchSize        = 64
	defaultWBFlushInterval    = 100 * time.Millisecond
	defaultInvalidationBroker = "default"
)

// NegativeCacheConfig configures caching of negative lookup misses ([OptionalEmpty]).
type NegativeCacheConfig struct {
	TTL     time.Duration
	Enabled bool
}

// L2CacheConfig configures the optional L2 distributed backing store.
type L2CacheConfig struct {
	Provider      string
	TTL           time.Duration
	GenRefreshTTL time.Duration
}

// WriteBehindConfig configures asynchronous L2 write-behind batching.
type WriteBehindConfig struct {
	FlushInterval time.Duration
	BufferSize    int
	BatchSize     int
}

// InvalidationConfig controls cross-instance invalidation transport and which local
// invalidation reasons are published to [InvalidationBus].
type InvalidationConfig struct {
	Broker               string
	Topic                string
	Mode                 InvalidationMode
	PropagateWrites      bool
	PropagateDeletes     bool
	PropagateClears      bool
	PropagateEvictions   bool
	PropagateExpirations bool
}

// CacheConfig holds the effective configuration for a named cache instance.
type CacheConfig struct {
	CustomPolicy    string
	L2              L2CacheConfig
	Invalidation    InvalidationConfig
	WriteBehind     WriteBehindConfig
	NegativeCache   NegativeCacheConfig
	TTL             time.Duration
	TTI             time.Duration
	TTLJitter       float64
	JanitorInterval time.Duration
	MaxCost         int64
	MaxEntries      int
	Shards          int
	Policy          EvictionPolicyType
	WriteMode       WriteMode
	FailMode        FailMode
	CloneMode       CloneMode
	Codec           CodecType
	Compression     CompressionType
}

// EntryOptions holds per-operation overrides for Set / SetMany / GetOrLoad.
type EntryOptions struct {
	TTL    time.Duration
	TTI    time.Duration
	Cost   int64
	HasTTL bool
	HasTTI bool
	SkipL1 bool
	SkipL2 bool
}

// EntryOption mutates [EntryOptions].
type EntryOption func(*EntryOptions)

// CacheOptions holds programmatic overrides passed to cache construction.
type CacheOptions[K comparable, V any] struct {
	Config          *CacheConfig
	Policy          EvictionPolicy[K]
	L2Store         L2Store
	Codec           Codec
	Weigher         Weigher[K, V]
	Copier          Copier[V]
	KeyEncoder      KeyEncoder[K]
	Clock           Clock
	InvalidationBus InvalidationBus
	Logger          Logging
	InstanceID      string
	KeyPrefix       string
	Listeners       []CacheEventListener
	DisableL2       bool
}

// CacheOption configures a typed [Cache] instance.
type CacheOption[K comparable, V any] func(*CacheOptions[K, V])

// DefaultCacheConfig returns a valid [CacheConfig] populated with production defaults.
func DefaultCacheConfig() CacheConfig {
	return CacheConfig{
		Policy:          EvictionPolicies.SIEVE,
		MaxEntries:      defaultMaxEntries,
		MaxCost:         0,
		Shards:          defaultShards,
		TTL:             defaultTTL,
		TTI:             0,
		TTLJitter:       0,
		JanitorInterval: defaultJanitorInterval,
		CloneMode:       CloneModes.NONE,
		Codec:           CodecTypes.JSON,
		Compression:     CompressionTypes.NONE,
		WriteMode:       WriteModes.WRITE_THROUGH,
		FailMode:        FailModes.FAIL_OPEN,
		NegativeCache: NegativeCacheConfig{
			Enabled: false,
			TTL:     defaultNegativeTTL,
		},
		L2: L2CacheConfig{
			Provider:      "",
			TTL:           defaultL2TTL,
			GenRefreshTTL: defaultGenRefreshTTL,
		},
		WriteBehind: WriteBehindConfig{
			BufferSize:    defaultWBBufferSize,
			BatchSize:     defaultWBBatchSize,
			FlushInterval: defaultWBFlushInterval,
		},
		Invalidation: InvalidationConfig{
			Mode:                 InvalidationModes.AUTO,
			Broker:               defaultInvalidationBroker,
			Topic:                "",
			PropagateWrites:      true,
			PropagateDeletes:     true,
			PropagateClears:      true,
			PropagateEvictions:   false,
			PropagateExpirations: false,
		},
	}
}

// Validate verifies that the [CacheConfig] contains consistent, legal values.
func (c *CacheConfig) Validate() Error {
	if c.MaxEntries < 0 {
		return NewCacheError(CacheConfigErrorName, "maxEntries must be >= 0", "maxEntries", c.MaxEntries)
	}
	if c.MaxCost < 0 {
		return NewCacheError(CacheConfigErrorName, "maxCost must be >= 0", "maxCost", c.MaxCost)
	}
	if c.Shards < 1 {
		return NewCacheError(CacheConfigErrorName, "shards must be >= 1", "shards", c.Shards)
	}
	if c.TTL < 0 {
		return NewCacheError(CacheConfigErrorName, "ttl must be >= 0", "ttl", c.TTL)
	}
	if c.TTI < 0 {
		return NewCacheError(CacheConfigErrorName, "tti must be >= 0", "tti", c.TTI)
	}
	if math.IsNaN(c.TTLJitter) || c.TTLJitter < 0 || c.TTLJitter > 1 {
		return NewCacheError(CacheConfigErrorName, "ttlJitter must be within [0, 1]", "ttlJitter", c.TTLJitter)
	}
	if c.JanitorInterval < 0 {
		return NewCacheError(CacheConfigErrorName, "janitorInterval must be >= 0", "janitorInterval", c.JanitorInterval)
	}
	if c.NegativeCache.TTL < 0 {
		return NewCacheError(CacheConfigErrorName, "negativeCache.ttl must be >= 0", "ttl", c.NegativeCache.TTL)
	}
	if c.L2.TTL < 0 {
		return NewCacheError(CacheConfigErrorName, "l2.ttl must be >= 0", "ttl", c.L2.TTL)
	}
	if c.L2.GenRefreshTTL < 0 {
		return NewCacheError(CacheConfigErrorName, "l2.genRefreshTtl must be >= 0", "genRefreshTtl", c.L2.GenRefreshTTL)
	}
	if c.WriteMode == WriteModes.WRITE_BEHIND {
		if c.WriteBehind.BufferSize < 1 {
			return NewCacheError(CacheConfigErrorName, "writeBehind.bufferSize must be >= 1", "bufferSize", c.WriteBehind.BufferSize)
		}
		if c.WriteBehind.BatchSize < 1 {
			return NewCacheError(CacheConfigErrorName, "writeBehind.batchSize must be >= 1", "batchSize", c.WriteBehind.BatchSize)
		}
		if c.WriteBehind.FlushInterval <= 0 {
			return NewCacheError(CacheConfigErrorName, "writeBehind.flushInterval must be > 0", "flushInterval", c.WriteBehind.FlushInterval)
		}
	}
	return nil
}

// ShouldPropagate reports whether the given [InvalidationReason] should be broadcast over [InvalidationBus].
func (c InvalidationConfig) ShouldPropagate(reason InvalidationReason) bool {
	if c.Mode == InvalidationModes.NONE {
		return false
	}
	switch reason {
	case InvalidationReasons.DELETE:
		return c.PropagateDeletes
	case InvalidationReasons.CLEAR:
		return c.PropagateClears
	case InvalidationReasons.EVICTION:
		return c.PropagateEvictions
	case InvalidationReasons.EXPIRED:
		return c.PropagateExpirations
	default:
		return c.PropagateWrites
	}
}

// ApplyEntryOptions builds an [EntryOptions] struct from functional options.
func ApplyEntryOptions(opts ...EntryOption) EntryOptions {
	var o EntryOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	return o
}

// WithTTL sets a per-entry TTL override (0 disables TTL for this entry).
func WithTTL(d time.Duration) EntryOption {
	return func(o *EntryOptions) {
		o.TTL = d
		o.HasTTL = true
	}
}

// WithTTI sets a per-entry TTI (sliding expiration) override.
func WithTTI(d time.Duration) EntryOption {
	return func(o *EntryOptions) {
		o.TTI = d
		o.HasTTI = true
	}
}

// WithCost specifies an explicit cost weight for this entry.
func WithCost(cost int64) EntryOption {
	return func(o *EntryOptions) {
		o.Cost = cost
	}
}

// WithSkipL1 skips writing to L1 for this operation.
func WithSkipL1() EntryOption {
	return func(o *EntryOptions) {
		o.SkipL1 = true
	}
}

// WithSkipL2 skips writing to L2 for this operation.
func WithSkipL2() EntryOption {
	return func(o *EntryOptions) {
		o.SkipL2 = true
	}
}

// WithConfig overrides the cache's [CacheConfig].
//
//nolint:gocritic // hugeParam: value parameter preserves ergonomic WithConfig(DefaultCacheConfig()) usage
func WithConfig[K comparable, V any](cfg CacheConfig) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		c := cfg
		o.Config = &c
	}
}

// WithEvictionPolicy injects a custom L1 [EvictionPolicy] implementation.
func WithEvictionPolicy[K comparable, V any](policy EvictionPolicy[K]) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Policy = policy
	}
}

// WithL2Store explicitly binds an [L2Store] backend to the cache.
func WithL2Store[K comparable, V any](store L2Store) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.L2Store = store
	}
}

// WithDisableL2 forces the cache to run in L1-only mode even if config specifies an L2 provider.
func WithDisableL2[K comparable, V any]() CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.DisableL2 = true
	}
}

// WithCodec overrides the serialization [Codec] used for L2 and codec cloning.
func WithCodec[K comparable, V any](codec Codec) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Codec = codec
	}
}

// WithWeigher sets a custom [Weigher] for cost-bounded L1 eviction.
func WithWeigher[K comparable, V any](weigher Weigher[K, V]) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Weigher = weigher
	}
}

// WithCopier sets a custom [Copier] used when cloning L1 values.
func WithCopier[K comparable, V any](copier Copier[V]) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Copier = copier
	}
}

// WithKeyEncoder overrides how typed keys K are encoded to L2/invalidation string keys.
func WithKeyEncoder[K comparable, V any](encoder KeyEncoder[K]) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.KeyEncoder = encoder
	}
}

// WithClock sets a custom [Clock] (useful for deterministic tests).
func WithClock[K comparable, V any](clock Clock) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Clock = clock
	}
}

// WithEventListeners appends one or more [CacheEventListener] hooks.
func WithEventListeners[K comparable, V any](listeners ...CacheEventListener) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Listeners = append(o.Listeners, listeners...)
	}
}

// WithInvalidationBus attaches an [InvalidationBus] for cross-instance invalidation.
func WithInvalidationBus[K comparable, V any](bus InvalidationBus) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.InvalidationBus = bus
	}
}

// WithInstanceID sets the local node identifier used to suppress self-echo invalidation events.
func WithInstanceID[K comparable, V any](id string) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.InstanceID = id
	}
}

// WithKeyPrefix overrides the L2 namespace key prefix.
func WithKeyPrefix[K comparable, V any](prefix string) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.KeyPrefix = prefix
	}
}

// WithLogger sets the Rays [Logging] instance used by the cache.
func WithLogger[K comparable, V any](logger Logging) CacheOption[K, V] {
	return func(o *CacheOptions[K, V]) {
		o.Logger = logger
	}
}
