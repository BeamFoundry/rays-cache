package valkey

import (
	"context"
	"crypto/tls"
	"net"
	"strconv"
	"time"

	vk "github.com/valkey-io/valkey-go"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultHost     = "127.0.0.1"
	defaultPort     = 6379
	defaultInstance = "primary"
	driverName      = "valkey"
)

// ValkeyConfigOverride can be implemented by a Beam to customize [vk.ClientOption] per instance.
type ValkeyConfigOverride interface {
	ValkeyConfigOverride(instance string, options *vk.ClientOption)
}

// ValkeyTLSConfigProvider can be implemented by a Beam to provide a [*tls.Config] per instance.
type ValkeyTLSConfigProvider interface {
	ValkeyTLSConfig(instance string) *tls.Config
}

type valkeyInstanceConfig struct {
	username   string
	password   string
	clientName string
	host       string
	addrs      []string
	port       int
	db         int
}

func (c *valkeyInstanceConfig) toClientOption() vk.ClientOption {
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
	return vk.ClientOption{
		InitAddress: addrs,
		Username:    c.username,
		Password:    c.password,
		ClientName:  c.clientName,
		SelectDB:    c.db,
	}
}

// ValkeyConfigurationProperties binds `rays.cache.l2.valkey` YAML configuration.
type ValkeyConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache.l2"`
	valkey                  map[string]valkeyInstanceConfig
}

var _, _ = any(&ValkeyConfigurationProperties{}).(Stereotype)

func (p *ValkeyConfigurationProperties) optionsFor(instance string) vk.ClientOption {
	if cfg, ok := p.valkey[instance]; ok {
		return cfg.toClientOption()
	}
	if cfg, ok := p.valkey[defaultInstance]; ok {
		return cfg.toClientOption()
	}
	var def valkeyInstanceConfig
	return def.toClientOption()
}

// Store implements [L2Store] and [NativePubSubProvider] backed by valkey-go.
type Store struct {
	client vk.Client
	pubsub *valkeyPubSub
	name   string
}

var _ NativePubSubProvider = (*Store)(nil)

var newValkeyClient = vk.NewClient

// NewStore creates a Valkey [L2Store] from [vk.ClientOption].
func NewStore(instance string, opts *vk.ClientOption) (*Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	var clientOpt vk.ClientOption
	if opts != nil {
		clientOpt = *opts
	}
	name := driverName + ":" + instance
	client, err := newValkeyClient(clientOpt)
	if err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", name)
	}
	return &Store{
		name:   name,
		client: client,
		pubsub: newValkeyPubSub(name, client),
	}, nil
}

// NewStoreWithClient wraps an existing [vk.Client] as an [L2Store].
func NewStoreWithClient(instance string, client vk.Client) *Store {
	if instance == "" {
		instance = defaultInstance
	}
	name := driverName + ":" + instance
	return &Store{
		name:   name,
		client: client,
		pubsub: newValkeyPubSub(name, client),
	}
}

func (s *Store) Name() string { return s.name }

// PubSub returns the native Valkey PUBLISH / SUBSCRIBE [messaging.PubSub] backed by this store's client.
func (s *Store) PubSub() messaging.PubSub {
	return s.pubsub
}

// Get fetches key and its remaining PTTL in a single pipelined DoMulti round-trip.
func (s *Store) Get(ctx context.Context, key string) (Optional[L2Entry], Error) {
	res := s.client.DoMulti(
		ctx,
		s.client.B().Get().Key(key).Build(),
		s.client.B().Pttl().Key(key).Build(),
	)
	val, err := res[0].AsBytes()
	if err != nil {
		if vk.IsValkeyNil(err) {
			return OptionalEmpty[L2Entry](), nil
		}
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	entry := L2Entry{Value: val}
	pttlMs, ttlErr := res[1].AsInt64()
	if ttlErr == nil && pttlMs <= 0 && pttlMs != -1 {
		// -2: key expired between GET and PTTL; 0: <1ms left. Treat as miss rather than persistent.
		return OptionalEmpty[L2Entry](), nil
	}
	if ttlErr == nil && pttlMs > 0 {
		entry.TTL = time.Duration(pttlMs) * time.Millisecond
		entry.HasTTL = true
	}
	return OptionalOf(entry), nil
}

// GetMany fetches all keys and their remaining PTTLs in a single pipelined DoMulti round-trip.
func (s *Store) GetMany(ctx context.Context, keys []string) (map[string]L2Entry, Error) {
	out := make(map[string]L2Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	cmds := make([]vk.Completed, 0, len(keys)*2)
	for _, k := range keys {
		cmds = append(cmds,
			s.client.B().Get().Key(k).Build(),
			s.client.B().Pttl().Key(k).Build(),
		)
	}
	results := s.client.DoMulti(ctx, cmds...)
	for i, k := range keys {
		val, err := results[i*2].AsBytes()
		if err != nil {
			if vk.IsValkeyNil(err) {
				continue
			}
			return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", k)
		}
		entry := L2Entry{Value: val}
		pttlMs, ttlErr := results[i*2+1].AsInt64()
		if ttlErr == nil && pttlMs <= 0 && pttlMs != -1 {
			continue
		}
		if ttlErr == nil && pttlMs > 0 {
			entry.TTL = time.Duration(pttlMs) * time.Millisecond
			entry.HasTTL = true
		}
		out[k] = entry
	}
	return out, nil
}

func pxTTL(ttl time.Duration) time.Duration {
	if ttl > 0 && ttl < time.Millisecond {
		return time.Millisecond
	}
	return ttl
}

func (s *Store) Set(ctx context.Context, key string, value []byte, ttl time.Duration) Error {
	var cmd vk.Completed
	if ttl > 0 {
		cmd = s.client.B().Set().Key(key).Value(vk.BinaryString(value)).Px(pxTTL(ttl)).Build()
	} else {
		cmd = s.client.B().Set().Key(key).Value(vk.BinaryString(value)).Build()
	}
	if err := s.client.Do(ctx, cmd).Error(); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return nil
}

func (s *Store) SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error {
	if len(entries) == 0 {
		return nil
	}
	cmds := make([]vk.Completed, 0, len(entries))
	effTTL := pxTTL(ttl)
	for k, v := range entries {
		if effTTL > 0 {
			cmds = append(cmds, s.client.B().Set().Key(k).Value(vk.BinaryString(v)).Px(effTTL).Build())
		} else {
			cmds = append(cmds, s.client.B().Set().Key(k).Value(vk.BinaryString(v)).Build())
		}
	}
	for _, r := range s.client.DoMulti(ctx, cmds...) {
		if err := r.Error(); err != nil {
			return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
		}
	}
	return nil
}

func (s *Store) Delete(ctx context.Context, keys ...string) Error {
	if len(keys) == 0 {
		return nil
	}
	if len(keys) == 1 {
		if err := s.client.Do(ctx, s.client.B().Del().Key(keys[0]).Build()).Error(); err != nil {
			return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", keys[0])
		}
		return nil
	}
	// Issue single-key DEL commands via DoMulti so Valkey Cluster routes each key to its own slot.
	cmds := make([]vk.Completed, len(keys))
	for i, k := range keys {
		cmds[i] = s.client.B().Del().Key(k).Build()
	}
	for _, r := range s.client.DoMulti(ctx, cmds...) {
		if err := r.Error(); err != nil {
			return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
		}
	}
	return nil
}

func (s *Store) GetGeneration(ctx context.Context, key string) (uint64, Error) {
	raw, err := s.client.Do(ctx, s.client.B().Get().Key(key).Build()).ToString()
	if err != nil {
		if vk.IsValkeyNil(err) {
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
	val, err := s.client.Do(ctx, s.client.B().Incr().Key(key).Build()).AsInt64()
	if err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return uint64(max(val, 0)), nil
}

func (s *Store) Close() Error {
	if s.pubsub != nil {
		//nolint:errcheck // valkeyPubSub.Close always returns nil
		_ = s.pubsub.Close()
	}
	s.client.Close()
	return nil
}

type valkeyStoreEngine struct {
	props       *ValkeyConfigurationProperties
	override    Optional[ValkeyConfigOverride]
	tlsProvider Optional[ValkeyTLSConfigProvider]
}

func (e *valkeyStoreEngine) Store(instance string) (L2Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	opts := e.props.optionsFor(instance)
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.ValkeyTLSConfig(instance); tlsCfg != nil {
			opts.TLSConfig = tlsCfg
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.ValkeyConfigOverride(instance, &opts)
	}
	return NewStore(instance, &opts)
}

// ValkeyAutoConfig registers the `valkey` [L2StoreEngine] Beam in the Rays container.
type ValkeyAutoConfig struct {
	Configuration

	props       *ValkeyConfigurationProperties    `@:"Inject"`
	override    Optional[ValkeyConfigOverride]    `@:"Inject"`
	tlsProvider Optional[ValkeyTLSConfigProvider] `@:"Inject"`
}

var _, _ = any(&ValkeyAutoConfig{}).(Stereotype)

// Valkey registers the qualified `valkey` [L2StoreEngine].
func (a *ValkeyAutoConfig) Valkey(_ struct {
	Qualifier `Name:"valkey"`
},
) L2StoreEngine {
	return &valkeyStoreEngine{
		props:       a.props,
		override:    a.override,
		tlsProvider: a.tlsProvider,
	}
}
