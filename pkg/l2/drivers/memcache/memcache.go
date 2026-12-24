package memcache

import (
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"time"

	mc "github.com/bradfitz/gomemcache/memcache"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	defaultHost     = "127.0.0.1"
	defaultPort     = 11211
	defaultInstance = "primary"
	driverName      = "memcache"
)

// MemcacheConfigOverride can be implemented by a Beam to customize [*mc.Client] per instance.
type MemcacheConfigOverride interface {
	MemcacheConfigOverride(instance string, client *mc.Client)
}

type memcacheInstanceConfig struct {
	host         string
	servers      []string
	timeout      time.Duration
	port         int
	maxIdleConns int
}

func (c memcacheInstanceConfig) serverList() []string {
	if len(c.servers) > 0 {
		return append([]string(nil), c.servers...)
	}
	host := c.host
	if host == "" {
		host = defaultHost
	}
	port := c.port
	if port <= 0 {
		port = defaultPort
	}
	return []string{net.JoinHostPort(host, strconv.Itoa(port))}
}

// MemcacheConfigurationProperties binds `rays.cache.l2.memcache` YAML configuration.
type MemcacheConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache.l2"`
	memcache                map[string]memcacheInstanceConfig
}

var _, _ = any(&MemcacheConfigurationProperties{}).(Stereotype)

func (p *MemcacheConfigurationProperties) configFor(instance string) memcacheInstanceConfig {
	if cfg, ok := p.memcache[instance]; ok {
		return cfg
	}
	if cfg, ok := p.memcache[defaultInstance]; ok {
		return cfg
	}
	return memcacheInstanceConfig{}
}

type memcacheClient interface {
	Get(key string) (*mc.Item, error)
	GetMulti(keys []string) (map[string]*mc.Item, error)
	Set(item *mc.Item) error
	Add(item *mc.Item) error
	Delete(key string) error
	Increment(key string, delta uint64) (uint64, error)
	Close() error
}

// Store implements [L2Store] backed by gomemcache.
type Store struct {
	client memcacheClient
	name   string
}

// NewStore creates a Memcached [L2Store] connected to servers.
func NewStore(instance string, timeout time.Duration, maxIdleConns int, servers ...string) *Store {
	if instance == "" {
		instance = defaultInstance
	}
	if len(servers) == 0 {
		servers = []string{net.JoinHostPort(defaultHost, strconv.Itoa(defaultPort))}
	}
	client := mc.New(servers...)
	if timeout > 0 {
		client.Timeout = timeout
	}
	if maxIdleConns > 0 {
		client.MaxIdleConns = maxIdleConns
	}
	return &Store{
		name:   driverName + ":" + instance,
		client: client,
	}
}

// NewStoreWithClient wraps an existing [*mc.Client] as an [L2Store].
func NewStoreWithClient(instance string, client *mc.Client) *Store {
	if instance == "" {
		instance = defaultInstance
	}
	return &Store{
		name:   driverName + ":" + instance,
		client: client,
	}
}

func (s *Store) Name() string { return s.name }

func (s *Store) Get(ctx context.Context, key string) (Optional[L2Entry], Error) {
	if err := ctx.Err(); err != nil {
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	item, err := s.client.Get(key)
	if err != nil {
		if errors.Is(err, mc.ErrCacheMiss) {
			return OptionalEmpty[L2Entry](), nil
		}
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return OptionalOf(L2Entry{Value: item.Value}), nil
}

func (s *Store) GetMany(ctx context.Context, keys []string) (map[string]L2Entry, Error) {
	if err := ctx.Err(); err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	out := make(map[string]L2Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	items, err := s.client.GetMulti(keys)
	if err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	for k, item := range items {
		out[k] = L2Entry{Value: item.Value}
	}
	return out, nil
}

func (s *Store) Set(ctx context.Context, key string, value []byte, ttl time.Duration) Error {
	if err := ctx.Err(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	if err := s.client.Set(&mc.Item{
		Key:        key,
		Value:      value,
		Expiration: ttlToMemcacheExpiration(ttl),
	}); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return nil
}

func (s *Store) SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error {
	for k, v := range entries {
		if err := s.Set(ctx, k, v, ttl); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, keys ...string) Error {
	if err := ctx.Err(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	for _, k := range keys {
		if err := s.client.Delete(k); err != nil && !errors.Is(err, mc.ErrCacheMiss) {
			return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", k)
		}
	}
	return nil
}

func (s *Store) GetGeneration(ctx context.Context, key string) (uint64, Error) {
	if err := ctx.Err(); err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	item, err := s.client.Get(key)
	if err != nil {
		if errors.Is(err, mc.ErrCacheMiss) {
			return 0, nil
		}
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	gen, parseErr := strconv.ParseUint(string(item.Value), 10, 64)
	if parseErr != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, parseErr, "store", s.name, "key", key)
	}
	return gen, nil
}

func (s *Store) BumpGeneration(ctx context.Context, key string) (uint64, Error) {
	if err := ctx.Err(); err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	val, err := s.client.Increment(key, 1)
	if err == nil {
		return val, nil
	}
	if !errors.Is(err, mc.ErrCacheMiss) {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	addErr := s.client.Add(&mc.Item{Key: key, Value: []byte("1")})
	if addErr == nil {
		return 1, nil
	}
	if errors.Is(addErr, mc.ErrNotStored) {
		val, incErr := s.client.Increment(key, 1)
		if incErr != nil {
			return 0, NewCacheWrappedError(CacheL2ErrorName, incErr, "store", s.name, "key", key)
		}
		return val, nil
	}
	return 0, NewCacheWrappedError(CacheL2ErrorName, addErr, "store", s.name, "key", key)
}

func (s *Store) Close() Error {
	if err := s.client.Close(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	return nil
}

func ttlToMemcacheExpiration(ttl time.Duration) int32 {
	if ttl <= 0 {
		return 0
	}
	secs := int64(math.Ceil(ttl.Seconds()))
	if secs > math.MaxInt32 {
		return math.MaxInt32
	}
	//nolint:gosec // G115: secs is bounded within [1, math.MaxInt32] above
	return int32(secs)
}

type memcacheStoreEngine struct {
	props    *MemcacheConfigurationProperties
	override Optional[MemcacheConfigOverride]
}

func (e *memcacheStoreEngine) Store(instance string) (L2Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	store := NewStore(instance, cfg.timeout, cfg.maxIdleConns, cfg.serverList()...)
	if ov, ok := e.override.Get(); ok {
		if raw, isMC := store.client.(*mc.Client); isMC {
			ov.MemcacheConfigOverride(instance, raw)
		}
	}
	return store, nil
}

// MemcacheAutoConfig registers the `memcache` [L2StoreEngine] Beam in the Rays container.
type MemcacheAutoConfig struct {
	Configuration

	props    *MemcacheConfigurationProperties `@:"Inject"`
	override Optional[MemcacheConfigOverride] `@:"Inject"`
}

var _, _ = any(&MemcacheAutoConfig{}).(Stereotype)

// Memcache registers the qualified `memcache` [L2StoreEngine].
func (a *MemcacheAutoConfig) Memcache(_ struct {
	Qualifier `Name:"memcache"`
},
) L2StoreEngine {
	return &memcacheStoreEngine{
		props:    a.props,
		override: a.override,
	}
}
