package core

import (
	"context"
	"time"

	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

// Cacheable is a marker interface embedded in repository structs (with optional struct tags
// such as `Name:"users" TTL:"5m" L2:"redis:primary" TxAware:"true"`) to opt in to
// repository-level caching without introducing a competing [InnerBeamPostConstruct].
type Cacheable interface {
	_Cacheable()
}

// Clock abstracts time retrieval for deterministic testing of TTL, TTI, and janitor sweeps.
type Clock interface {
	Now() time.Time
}

// SystemClock implements [Clock] using [time.Now].
type SystemClock struct{}

// Now returns the current system time.
func (SystemClock) Now() time.Time {
	return time.Now()
}

// EvictionPolicy defines the pluggable L1 replacement algorithm contract.
type EvictionPolicy[K comparable] interface {
	// Name returns the policy identifier (e.g. "SIEVE", "LRU").
	Name() string
	// OnAdd notifies the policy that key was inserted with the given cost and expiration time.
	OnAdd(key K, cost int64, expiry time.Time)
	// OnAccess notifies the policy that key was read (hit).
	OnAccess(key K)
	// OnUpdate notifies the policy that key's cost or expiration changed.
	OnUpdate(key K, cost int64, expiry time.Time)
	// OnRemove notifies the policy that key was explicitly removed or expired.
	OnRemove(key K)
	// Evict selects, removes, and returns the next victim key, or (zero, false) if empty.
	Evict() (K, bool)
	// Len returns the number of keys currently tracked by the policy.
	Len() int
	// Clear resets the policy state.
	Clear()
}

// Codec encodes and decodes cache values for L2 storage and codec-based cloning.
type Codec interface {
	// Name returns the codec identifier (e.g. "JSON", "GOB", "MSGPACK", "CBOR").
	Name() string
	// Marshal serializes value into bytes.
	Marshal(value any) ([]byte, Error)
	// Unmarshal deserializes bytes into dest (must be a non-nil pointer).
	Unmarshal(data []byte, dest any) Error
}

// Weigher computes a non-negative cost weight for an L1 entry when MaxCost > 0.
type Weigher[K comparable, V any] interface {
	Weigh(key K, value V) int64
}

// WeigherFunc adapts a function to [Weigher].
type WeigherFunc[K comparable, V any] func(key K, value V) int64

// Weigh invokes the underlying function.
func (f WeigherFunc[K, V]) Weigh(key K, value V) int64 {
	return f(key, value)
}

// Copier produces an isolated copy of value V for L1 value safety.
type Copier[V any] interface {
	Copy(value V) (V, Error)
}

// CopierFunc adapts a function to [Copier].
type CopierFunc[V any] func(value V) (V, Error)

// Copy invokes the underlying function.
func (f CopierFunc[V]) Copy(value V) (V, Error) {
	return f(value)
}

// KeyEncoder deterministically encodes a typed key K into a string suitable for L2 and invalidation events.
type KeyEncoder[K comparable] interface {
	EncodeKey(key K) (string, Error)
}

// KeyEncoderFunc adapts a function to [KeyEncoder].
type KeyEncoderFunc[K comparable] func(key K) (string, Error)

// EncodeKey invokes the underlying function.
func (f KeyEncoderFunc[K]) EncodeKey(key K) (string, Error) {
	return f(key)
}

// L2Entry represents a serialized payload retrieved from an [L2Store] along with optional remaining TTL.
type L2Entry struct {
	Value  []byte
	TTL    time.Duration
	HasTTL bool
}

// L2Store is the minimal remote backend contract implemented by Redis, Valkey, Memcached, or custom L2 drivers.
type L2Store interface {
	// Name returns the backend identifier (e.g. "redis:primary").
	Name() string
	// Get fetches a single entry and, when supported by the backend, its remaining TTL.
	Get(ctx context.Context, key string) (Optional[L2Entry], Error)
	// GetMany fetches multiple entries in a batch.
	GetMany(ctx context.Context, keys []string) (map[string]L2Entry, Error)
	// Set stores value under key with the given TTL (0 means no expiration).
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) Error
	// SetMany stores multiple entries in a batch with the given TTL.
	SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error
	// Delete removes one or more keys from the remote store.
	Delete(ctx context.Context, keys ...string) Error
	// GetGeneration returns the current namespace generation counter for key (0 if absent).
	GetGeneration(ctx context.Context, key string) (uint64, Error)
	// BumpGeneration atomically increments and returns the namespace generation counter for key.
	BumpGeneration(ctx context.Context, key string) (uint64, Error)
	// Close releases underlying client connections.
	Close() Error
}

// L2StoreEngine is implemented by L2 driver sub-modules and registered by Qualifier (e.g. "redis", "valkey", "memcache").
type L2StoreEngine interface {
	Store(instance string) (L2Store, Error)
}

// NativePubSubProvider is optionally implemented by an [L2Store] (such as Redis, Valkey,
// or Olric) that exposes native Pub/Sub messaging for cross-instance L1 invalidation.
type NativePubSubProvider interface {
	PubSub() messaging.PubSub
}

// CacheStatsSnapshot is an immutable point-in-time view of cache counters.
type CacheStatsSnapshot struct {
	L1Hits      int64
	L1Misses    int64
	L2Hits      int64
	L2Misses    int64
	Loads       int64
	LoadErrors  int64
	L2Errors    int64
	Sets        int64
	Deletes     int64
	Clears      int64
	Evictions   int64
	Expirations int64
	Entries     int64
	Cost        int64
}

// L1HitRatio returns L1Hits / (L1Hits + L1Misses), or 0 when no lookups have occurred.
//
//nolint:gocritic // hugeParam: immutable stats snapshot returned by value for fluent calls
func (s CacheStatsSnapshot) L1HitRatio() float64 {
	total := s.L1Hits + s.L1Misses
	if total == 0 {
		return 0
	}
	return float64(s.L1Hits) / float64(total)
}

// L2HitRatio returns L2Hits / (L2Hits + L2Misses), or 0 when no L2 lookups have occurred.
//
//nolint:gocritic // hugeParam: immutable stats snapshot returned by value for fluent calls
func (s CacheStatsSnapshot) L2HitRatio() float64 {
	total := s.L2Hits + s.L2Misses
	if total == 0 {
		return 0
	}
	return float64(s.L2Hits) / float64(total)
}

// OverallHitRatio returns (L1Hits + L2Hits) / (L1Hits + L1Misses), or 0 when no lookups have occurred.
//
//nolint:gocritic // hugeParam: immutable stats snapshot returned by value for fluent calls
func (s CacheStatsSnapshot) OverallHitRatio() float64 {
	total := s.L1Hits + s.L1Misses
	if total == 0 {
		return 0
	}
	return float64(s.L1Hits+s.L2Hits) / float64(total)
}

// CacheEvent describes a single cache lifecycle observation dispatched to [CacheEventListener].
type CacheEvent struct {
	Err       Error
	CacheName string
	Key       string
	Duration  time.Duration
	Tier      CacheTier
	Reason    InvalidationReason
}

// CacheEventListener receives cache lifecycle notifications for metrics, tracing, and auditing.
type CacheEventListener interface {
	OnHit(ctx context.Context, event *CacheEvent)
	OnMiss(ctx context.Context, event *CacheEvent)
	OnSet(ctx context.Context, event *CacheEvent)
	OnEvict(ctx context.Context, event *CacheEvent)
	OnDelete(ctx context.Context, event *CacheEvent)
	OnClear(ctx context.Context, event *CacheEvent)
	OnL2Error(ctx context.Context, event *CacheEvent)
}

// NoopCacheEventListener provides empty default methods so custom listeners can override only what they need.
type NoopCacheEventListener struct{}

func (NoopCacheEventListener) OnHit(context.Context, *CacheEvent)     {}
func (NoopCacheEventListener) OnMiss(context.Context, *CacheEvent)    {}
func (NoopCacheEventListener) OnSet(context.Context, *CacheEvent)     {}
func (NoopCacheEventListener) OnEvict(context.Context, *CacheEvent)   {}
func (NoopCacheEventListener) OnDelete(context.Context, *CacheEvent)  {}
func (NoopCacheEventListener) OnClear(context.Context, *CacheEvent)   {}
func (NoopCacheEventListener) OnL2Error(context.Context, *CacheEvent) {}

// InvalidationEvent is the wire-ready payload exchanged via [InvalidationBus] for cross-instance L1 coherency.
type InvalidationEvent struct {
	Timestamp  time.Time          `json:"timestamp"`
	InstanceID string             `json:"instance_id"`
	KeyPrefix  string             `json:"key_prefix,omitempty"`
	CacheName  string             `json:"cache_name"`
	Keys       []string           `json:"keys,omitempty"`
	Action     InvalidationAction `json:"action"`
	Reason     InvalidationReason `json:"reason"`
}

// InvalidationBus is the extension seam for broadcasting local L1 invalidations to peer instances
// (and receiving remote invalidations without re-broadcast loops).
type InvalidationBus interface {
	Publish(ctx context.Context, event *InvalidationEvent) Error
	Subscribe(handler func(context.Context, *InvalidationEvent) Error) Error
	Close() Error
}

// InvalidationBusAware is optionally implemented by an [UntypedCache] registered on [CacheManager]
// to declare which [InvalidationBus] route it is enrolled on for route-scoped remote invalidation.
type InvalidationBusAware interface {
	InvalidationBus() InvalidationBus
}

// UntypedCache exposes key-type-erased administrative and invalidation operations registered in [CacheManager].
type UntypedCache interface {
	Name() string
	Clear(ctx context.Context) Error
	DeleteEncoded(ctx context.Context, encodedKeys ...string) Error
	ApplyRemoteInvalidation(ctx context.Context, event *InvalidationEvent) Error
	Stats() CacheStatsSnapshot
	Close() Error
}

// Cache is the core generic tiered (L1 + optional L2) cache interface.
type Cache[K comparable, V any] interface {
	UntypedCache
	Get(ctx context.Context, key K) (Optional[V], Error)
	Set(ctx context.Context, key K, value V, opts ...EntryOption) Error
	GetOrLoad(
		ctx context.Context,
		key K,
		loader func(context.Context) (Optional[V], Error),
		opts ...EntryOption,
	) (Optional[V], Error)
	Delete(ctx context.Context, key K) Error
	GetMany(ctx context.Context, keys []K) (map[K]V, Error)
	SetMany(ctx context.Context, entries map[K]V, opts ...EntryOption) Error
	DeleteMany(ctx context.Context, keys []K) Error
}

// CacheManager coordinates named caches, YAML configuration, L2 engines, codecs, listeners,
// and cross-instance invalidation routing within a Rays application context.
type CacheManager interface {
	Manager
	InstanceID() string
	KeyPrefix() string
	ConfigFor(name string) CacheConfig
	Register(cache UntypedCache) Error
	Lookup(name string) Optional[UntypedCache]
	Names() []string
	Stats() map[string]CacheStatsSnapshot
	ClearAll(ctx context.Context) Error
	ResolveL2(provider string) (Optional[L2Store], Error)
	ResolveCodec(codecType CodecType, compression CompressionType) (Codec, Error)
	EventListeners() []CacheEventListener
	InvalidationBus() Optional[InvalidationBus]
	ResolveInvalidationBus(cfg *CacheConfig, keyPrefix string, l2Store Optional[L2Store]) (Optional[InvalidationBus], Error)
	Clock() Clock
	Logger() Logging
	ApplyRemoteInvalidation(ctx context.Context, event *InvalidationEvent) Error
	Close() Error
}
