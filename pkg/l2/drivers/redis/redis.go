package redis

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultHost     = "127.0.0.1"
	defaultPort     = 6379
	defaultInstance = "primary"
	driverName      = "redis"
)

// RedisConfigOverride can be implemented by a Beam to customize [*goredis.UniversalOptions] per instance.
type RedisConfigOverride interface {
	RedisConfigOverride(instance string, options *goredis.UniversalOptions)
}

// RedisTLSConfigProvider can be implemented by a Beam to provide a [*tls.Config] per instance.
type RedisTLSConfigProvider interface {
	RedisTLSConfig(instance string) *tls.Config
}

type redisInstanceConfig struct {
	masterName   string
	username     string
	password     string
	clientName   string
	host         string
	addrs        []string
	dialTimeout  time.Duration
	readTimeout  time.Duration
	writeTimeout time.Duration
	port         int
	db           int
	poolSize     int
}

func (c *redisInstanceConfig) toUniversalOptions() *goredis.UniversalOptions {
	addrs := append([]string(nil), c.addrs...)
	if len(addrs) == 0 {
		host := c.host
		if host == "" {
			host = defaultHost
		}
		port := c.port
		if port <= 0 {
			port = defaultPort
		}
		addrs = []string{net.JoinHostPort(host, strconv.Itoa(port))}
	}
	return &goredis.UniversalOptions{
		Addrs:        addrs,
		MasterName:   c.masterName,
		Username:     c.username,
		Password:     c.password,
		ClientName:   c.clientName,
		DB:           c.db,
		PoolSize:     c.poolSize,
		DialTimeout:  c.dialTimeout,
		ReadTimeout:  c.readTimeout,
		WriteTimeout: c.writeTimeout,
	}
}

// RedisConfigurationProperties binds `rays.cache.l2.redis` YAML configuration.
type RedisConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache.l2"`
	redis                   map[string]redisInstanceConfig
}

var _, _ = any(&RedisConfigurationProperties{}).(Stereotype)

func (p *RedisConfigurationProperties) optionsFor(instance string) *goredis.UniversalOptions {
	if cfg, ok := p.redis[instance]; ok {
		return cfg.toUniversalOptions()
	}
	if cfg, ok := p.redis[defaultInstance]; ok {
		return cfg.toUniversalOptions()
	}
	var def redisInstanceConfig
	return def.toUniversalOptions()
}

type redisClient interface {
	Pipeline() goredis.Pipeliner
	Get(ctx context.Context, key string) *goredis.StringCmd
	Set(ctx context.Context, key string, value any, expiration time.Duration) *goredis.StatusCmd
	Del(ctx context.Context, keys ...string) *goredis.IntCmd
	Incr(ctx context.Context, key string) *goredis.IntCmd
	Publish(ctx context.Context, channel string, message any) *goredis.IntCmd
	Subscribe(ctx context.Context, channels ...string) *goredis.PubSub
	Close() error
}

// Store implements [L2Store] and [NativePubSubProvider] backed by go-redis/v9 (single node, sentinel, or cluster).
type Store struct {
	client redisClient
	pubsub *redisPubSub
	name   string
}

var _ NativePubSubProvider = (*Store)(nil)

// NewStore creates a Redis [L2Store] from [goredis.UniversalOptions].
func NewStore(instance string, opts *goredis.UniversalOptions) *Store {
	if instance == "" {
		instance = defaultInstance
	}
	if opts == nil {
		var def redisInstanceConfig
		opts = def.toUniversalOptions()
	}
	name := driverName + ":" + instance
	client := goredis.NewUniversalClient(opts)
	return &Store{
		name:   name,
		client: client,
		pubsub: newRedisPubSub(name, client),
	}
}

// NewStoreWithClient wraps an existing [goredis.UniversalClient] as an [L2Store].
func NewStoreWithClient(instance string, client goredis.UniversalClient) *Store {
	if instance == "" {
		instance = defaultInstance
	}
	name := driverName + ":" + instance
	return &Store{
		name:   name,
		client: client,
		pubsub: newRedisPubSub(name, client),
	}
}

func (s *Store) Name() string { return s.name }

// PubSub returns the native Redis PUBLISH / SUBSCRIBE [messaging.PubSub] backed by this store's client.
func (s *Store) PubSub() messaging.PubSub {
	return s.pubsub
}

// Get fetches key and its remaining PTTL in a single pipelined round-trip.
func (s *Store) Get(ctx context.Context, key string) (Optional[L2Entry], Error) {
	pipe := s.client.Pipeline()
	getCmd := pipe.Get(ctx, key)
	pttlCmd := pipe.PTTL(ctx, key)
	_, execErr := pipe.Exec(ctx)
	if execErr != nil && !errors.Is(execErr, goredis.Nil) {
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, execErr, "store", s.name, "key", key)
	}
	val, err := getCmd.Bytes()
	if errors.Is(err, goredis.Nil) {
		return OptionalEmpty[L2Entry](), nil
	}
	entry := L2Entry{Value: val}
	ttl, ttlErr := pttlCmd.Result()
	if ttlErr == nil && ttl <= 0 && ttl != -1 {
		// -2: key expired between GET and PTTL; 0: <1ms left. Treat as miss rather than persistent.
		return OptionalEmpty[L2Entry](), nil
	}
	if ttlErr == nil && ttl > 0 {
		entry.TTL = ttl
		entry.HasTTL = true
	}
	return OptionalOf(entry), nil
}

// GetMany fetches all keys and their remaining PTTLs in a single pipelined round-trip.
func (s *Store) GetMany(ctx context.Context, keys []string) (map[string]L2Entry, Error) {
	out := make(map[string]L2Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	pipe := s.client.Pipeline()
	getCmds := make([]*goredis.StringCmd, len(keys))
	ttlCmds := make([]*goredis.DurationCmd, len(keys))
	for i, k := range keys {
		getCmds[i] = pipe.Get(ctx, k)
		ttlCmds[i] = pipe.PTTL(ctx, k)
	}
	_, execErr := pipe.Exec(ctx)
	if execErr != nil && !errors.Is(execErr, goredis.Nil) {
		return nil, NewCacheWrappedError(CacheL2ErrorName, execErr, "store", s.name)
	}
	for i, k := range keys {
		val, err := getCmds[i].Bytes()
		if err != nil {
			if errors.Is(err, goredis.Nil) {
				continue
			}
			return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", k)
		}
		entry := L2Entry{Value: val}
		ttl, ttlErr := ttlCmds[i].Result()
		if ttlErr == nil && ttl <= 0 && ttl != -1 {
			continue
		}
		if ttlErr == nil && ttl > 0 {
			entry.TTL = ttl
			entry.HasTTL = true
		}
		out[k] = entry
	}
	return out, nil
}

func (s *Store) Set(ctx context.Context, key string, value []byte, ttl time.Duration) Error {
	if err := s.client.Set(ctx, key, value, ttl).Err(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return nil
}

func (s *Store) SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error {
	if len(entries) == 0 {
		return nil
	}
	pipe := s.client.Pipeline()
	for k, v := range entries {
		pipe.Set(ctx, k, v, ttl)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, keys ...string) Error {
	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		if err := s.client.Del(ctx, keys[0]).Err(); err != nil {
			return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", keys[0])
		}
		return nil
	}
	// Issue single-key DEL commands in a pipeline so Redis Cluster routes each key to its own slot.
	pipe := s.client.Pipeline()
	for _, k := range keys {
		pipe.Del(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	return nil
}

func (s *Store) GetGeneration(ctx context.Context, key string) (uint64, Error) {
	raw, err := s.client.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return 0, nil
		}
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	gen, parseErr := strconv.ParseUint(raw, 10, 64)
	if parseErr != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, parseErr, "store", s.name, "key", key)
	}
	return gen, nil
}

func (s *Store) BumpGeneration(ctx context.Context, key string) (uint64, Error) {
	val, err := s.client.Incr(ctx, key).Result()
	if err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return uint64(max(val, 0)), nil
}

func (s *Store) Close() Error {
	if s.pubsub != nil {
		//nolint:errcheck // Best-effort unsubscribe before closing underlying Redis client
		_ = s.pubsub.Close()
	}
	if err := s.client.Close(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	return nil
}

type redisStoreEngine struct {
	props       *RedisConfigurationProperties
	override    Optional[RedisConfigOverride]
	tlsProvider Optional[RedisTLSConfigProvider]
}

func (e *redisStoreEngine) Store(instance string) (L2Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	opts := e.props.optionsFor(instance)
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.RedisTLSConfig(instance); tlsCfg != nil {
			opts.TLSConfig = tlsCfg
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.RedisConfigOverride(instance, opts)
	}
	return NewStore(instance, opts), nil
}

// RedisAutoConfig registers the `redis` [L2StoreEngine] Beam in the Rays container.
type RedisAutoConfig struct {
	Configuration

	props       *RedisConfigurationProperties    `@:"Inject"`
	override    Optional[RedisConfigOverride]    `@:"Inject"`
	tlsProvider Optional[RedisTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&RedisAutoConfig{}).(Stereotype)

// Redis registers the qualified `redis` [L2StoreEngine].
func (a *RedisAutoConfig) Redis(_ struct {
	Qualifier `Name:"redis"`
},
) L2StoreEngine {
	return &redisStoreEngine{
		props:       a.props,
		override:    a.override,
		tlsProvider: a.tlsProvider,
	}
}
