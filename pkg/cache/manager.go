package cache

import (
	"context"
	"maps"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/BeamFoundry/rays-cache/pkg/codec"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const defaultL2Instance = "primary"

//nolint:gocritic // regexpSimplify false positive on optional brace capture group matching Rays tag grammar
var reCacheRefTag = regexp.MustCompile(`([A-Z][A-Za-z]*)(?:{([^}]*)}|)`)

// ManagerConfig holds the top-level settings for [DefaultCacheManager].
type ManagerConfig struct {
	NamedConfigs map[string]CacheConfig
	InstanceID   string
	KeyPrefix    string
	Defaults     CacheConfig
}

// DefaultCacheManager is the standard [CacheManager] implementation wired by Rays autoconfig
// or constructed directly with [NewCacheManager].
type DefaultCacheManager struct {
	Manager
	invalidationBus Optional[InvalidationBus]
	clock           Clock
	logger          Logging
	caches          map[string]UntypedCache
	namedConfigs    map[string]CacheConfig
	l2Engines       map[string]L2StoreEngine
	l2Stores        map[string]L2Store
	instanceID      string
	keyPrefix       string
	listeners       []CacheEventListener
	defaults        CacheConfig
	mu              sync.RWMutex
	closed          bool
}

// NewCacheManager constructs a [DefaultCacheManager] with the provided configuration and dependencies.
func NewCacheManager(
	cfg *ManagerConfig,
	l2Engines map[string]L2StoreEngine,
	listeners []CacheEventListener,
	bus Optional[InvalidationBus],
	clock Clock,
	logger Logging,
) *DefaultCacheManager {
	if cfg == nil {
		cfg = &ManagerConfig{}
	}
	instanceID := strings.TrimSpace(cfg.InstanceID)
	if instanceID == "" {
		instanceID = uuid.NewString()
	}
	keyPrefix := strings.TrimSpace(cfg.KeyPrefix)
	if keyPrefix == "" {
		keyPrefix = defaultKeyPrefix
	}
	defaults := cfg.Defaults
	if defaults.Shards == 0 {
		defaults = DefaultCacheConfig()
	}
	if clock == nil {
		clock = SystemClock{}
	}
	named := make(map[string]CacheConfig, len(cfg.NamedConfigs))
	maps.Copy(named, cfg.NamedConfigs)
	engines := make(map[string]L2StoreEngine, len(l2Engines))
	maps.Copy(engines, l2Engines)
	return &DefaultCacheManager{
		defaults:        defaults,
		namedConfigs:    named,
		caches:          make(map[string]UntypedCache),
		l2Engines:       engines,
		l2Stores:        make(map[string]L2Store),
		listeners:       append([]CacheEventListener(nil), listeners...),
		invalidationBus: bus,
		clock:           clock,
		logger:          logger,
		instanceID:      instanceID,
		keyPrefix:       keyPrefix,
	}
}

// SubscribeInvalidation subscribes the manager to its configured [InvalidationBus], if present.
func (m *DefaultCacheManager) SubscribeInvalidation() Error {
	bus, ok := m.invalidationBus.Get()
	if !ok {
		return nil
	}
	return bus.Subscribe(m.ApplyRemoteInvalidation)
}

func (m *DefaultCacheManager) InstanceID() string { return m.instanceID }
func (m *DefaultCacheManager) KeyPrefix() string  { return m.keyPrefix }
func (m *DefaultCacheManager) Clock() Clock       { return m.clock }
func (m *DefaultCacheManager) Logger() Logging    { return m.logger }

func (m *DefaultCacheManager) EventListeners() []CacheEventListener {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]CacheEventListener(nil), m.listeners...)
}

func (m *DefaultCacheManager) InvalidationBus() Optional[InvalidationBus] {
	return m.invalidationBus
}

func (m *DefaultCacheManager) ConfigFor(name string) CacheConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if cfg, ok := m.namedConfigs[name]; ok {
		return cfg
	}
	return m.defaults
}

func (m *DefaultCacheManager) Register(cache UntypedCache) Error {
	if cache == nil {
		return NewCacheError(CacheConfigErrorName, "cannot register nil cache")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return NewCacheError(CacheClosedErrorName, "cache manager is closed")
	}
	if _, exists := m.caches[cache.Name()]; exists {
		return NewCacheError(CacheConfigErrorName, "cache already registered", "cache", cache.Name())
	}
	m.caches[cache.Name()] = cache
	return nil
}

func (m *DefaultCacheManager) Lookup(name string) Optional[UntypedCache] {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if c, ok := m.caches[name]; ok {
		return OptionalOf(c)
	}
	return OptionalEmpty[UntypedCache]()
}

func (m *DefaultCacheManager) Names() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	names := make([]string, 0, len(m.caches))
	for name := range m.caches {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

func (m *DefaultCacheManager) Stats() map[string]CacheStatsSnapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	stats := make(map[string]CacheStatsSnapshot, len(m.caches))
	for name, c := range m.caches {
		stats[name] = c.Stats()
	}
	return stats
}

func (m *DefaultCacheManager) ClearAll(ctx context.Context) Error {
	m.mu.RLock()
	list := make([]UntypedCache, 0, len(m.caches))
	for _, c := range m.caches {
		list = append(list, c)
	}
	m.mu.RUnlock()

	var firstErr Error
	for _, c := range list {
		if err := c.Clear(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func (m *DefaultCacheManager) ResolveL2(provider string) (Optional[L2Store], Error) {
	trimmed := strings.TrimSpace(provider)
	if trimmed == "" {
		return OptionalEmpty[L2Store](), nil
	}

	driverName := trimmed
	instanceName := defaultL2Instance
	if parts := strings.SplitN(trimmed, ":", 2); len(parts) == 2 {
		driverName = strings.TrimSpace(parts[0])
		if inst := strings.TrimSpace(parts[1]); inst != "" {
			instanceName = inst
		}
	}
	cacheKey := driverName + ":" + instanceName

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return OptionalEmpty[L2Store](), NewCacheError(CacheClosedErrorName, "cache manager is closed")
	}
	if store, ok := m.l2Stores[cacheKey]; ok {
		return OptionalOf(store), nil
	}
	engine, ok := m.l2Engines[driverName]
	if !ok {
		return OptionalEmpty[L2Store](), NewCacheError(CacheConfigErrorName, "unknown L2 cache driver", "driver", driverName)
	}
	store, err := engine.Store(instanceName)
	if err != nil {
		return OptionalEmpty[L2Store](), err
	}
	m.l2Stores[cacheKey] = store
	return OptionalOf(store), nil
}

func (m *DefaultCacheManager) ResolveCodec(codecType CodecType, compression CompressionType) (Codec, Error) {
	return codec.Resolve(codecType, compression)
}

func (m *DefaultCacheManager) ApplyRemoteInvalidation(ctx context.Context, event *InvalidationEvent) Error {
	if event == nil || (event.InstanceID != "" && event.InstanceID == m.instanceID) {
		return nil
	}
	if event.CacheName != "" {
		if c, ok := m.Lookup(event.CacheName).Get(); ok {
			return c.ApplyRemoteInvalidation(ctx, event)
		}
		return nil
	}
	m.mu.RLock()
	list := make([]UntypedCache, 0, len(m.caches))
	for _, c := range m.caches {
		list = append(list, c)
	}
	m.mu.RUnlock()
	for _, c := range list {
		if err := c.ApplyRemoteInvalidation(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

func (m *DefaultCacheManager) Close() Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	caches := make([]UntypedCache, 0, len(m.caches))
	for _, c := range m.caches {
		caches = append(caches, c)
	}
	stores := make([]L2Store, 0, len(m.l2Stores))
	for _, s := range m.l2Stores {
		stores = append(stores, s)
	}
	m.mu.Unlock()

	var firstErr Error
	for _, c := range caches {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, s := range stores {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

type l2Aware interface {
	HasL2() bool
}

func checkExistingCompatibility[K comparable, V any](existing UntypedCache, name string, opts *CacheOptions[K, V]) (Cache[K, V], Error) {
	typed, valid := existing.(Cache[K, V])
	if !valid {
		return nil, NewCacheError(CacheConfigErrorName, "registered cache has incompatible key/value types", "cache", name)
	}
	if opts.DisableL2 {
		if aware, ok := existing.(l2Aware); ok && aware.HasL2() {
			return nil, NewCacheError(CacheConfigErrorName, "registered cache has L2 enabled but caller requested L1-only mode", "cache", name)
		}
	}
	return typed, nil
}

// GetCache retrieves an existing typed [Cache] named name from manager, or creates and registers
// a new one configured from manager.ConfigFor(name) and any programmatic opts.
func GetCache[K comparable, V any](
	manager CacheManager,
	name string,
	opts ...CacheOption[K, V],
) (Cache[K, V], Error) {
	if manager == nil {
		return nil, NewCacheError(CacheConfigErrorName, "cache manager cannot be nil")
	}
	if name == "" {
		return nil, NewCacheError(CacheConfigErrorName, "cache name cannot be empty")
	}

	var o CacheOptions[K, V]
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}

	if existing, ok := manager.Lookup(name).Get(); ok {
		return checkExistingCompatibility[K, V](existing, name, &o)
	}

	cfg := manager.ConfigFor(name)
	if o.Config != nil {
		cfg = *o.Config
	}

	resolvedOpts := make([]CacheOption[K, V], 0, len(opts)+8)
	resolvedOpts = append(resolvedOpts,
		WithConfig[K, V](cfg),
		WithInstanceID[K, V](manager.InstanceID()),
		WithKeyPrefix[K, V](manager.KeyPrefix()),
		WithClock[K, V](manager.Clock()),
		WithLogger[K, V](manager.Logger()),
		WithEventListeners[K, V](manager.EventListeners()...),
	)
	if bus, ok := manager.InvalidationBus().Get(); ok {
		resolvedOpts = append(resolvedOpts, WithInvalidationBus[K, V](bus))
	}
	if o.Codec == nil {
		c, err := manager.ResolveCodec(cfg.Codec, cfg.Compression)
		if err != nil {
			return nil, err
		}
		resolvedOpts = append(resolvedOpts, WithCodec[K, V](c))
	}
	if !o.DisableL2 && o.L2Store == nil && cfg.L2.Provider != "" {
		l2Opt, err := manager.ResolveL2(cfg.L2.Provider)
		if err != nil {
			return nil, err
		}
		if store, ok := l2Opt.Get(); ok {
			resolvedOpts = append(resolvedOpts, WithL2Store[K, V](store))
		}
	}
	resolvedOpts = append(resolvedOpts, opts...)

	created, err := NewCache[K, V](name, resolvedOpts...)
	if err != nil {
		return nil, err
	}
	if regErr := manager.Register(created); regErr != nil {
		// Handle concurrent creation race cleanly by returning the winner if types match.
		//nolint:errcheck // Closing duplicate local instance after concurrent registration race
		_ = created.Close()
		if existing, ok := manager.Lookup(name).Get(); ok {
			return checkExistingCompatibility[K, V](existing, name, &o)
		}
		return nil, regErr
	}
	return created, nil
}

type cacheRefBinder interface {
	bindCache(manager CacheManager, spec *cacheRefSpec) Error
}

// CacheRef is a typed cache holder that can be declared as a field on any Rays Service/Component
// using `@:"Cache{Name=users}"` (or shorthand `@:"Cache{users}"`) and bound automatically via
// an embedded [CacheRefs] inner beam or [BindCacheRefs].
type CacheRef[K comparable, V any] struct {
	cache Cache[K, V]
}

// Cache returns the bound [Cache] instance (or nil if unbound).
func (r *CacheRef[K, V]) Cache() Cache[K, V] {
	return r.cache
}

func (r *CacheRef[K, V]) bindCache(manager CacheManager, spec *cacheRefSpec) Error {
	cfg := manager.ConfigFor(spec.name)
	if spec.hasTTL {
		cfg.TTL = spec.ttl
	}
	if spec.hasTTI {
		cfg.TTI = spec.tti
	}
	opts := []CacheOption[K, V]{WithConfig[K, V](cfg)}
	if spec.l1Only {
		opts = append(opts, WithDisableL2[K, V]())
	}
	c, err := GetCache[K, V](manager, spec.name, opts...)
	if err != nil {
		return err
	}
	r.cache = c
	return nil
}

// CacheRefs is an embeddable inner beam (implementing [InnerBeamPostConstruct]) that automatically
// binds every [CacheRef] field tagged with `@:"Cache{...}"` on its enclosing Beam.
type CacheRefs struct {
	manager CacheManager `@:"Inject"`
}

// PostConstruct binds all `@:"Cache{...}"`-tagged [CacheRef] fields on parent.
func (r *CacheRefs) PostConstruct(parent any) Error {
	return BindCacheRefs(parent, r.manager)
}

// BindCacheRefs inspects parent (a pointer to a struct) and binds every [CacheRef] field annotated
// with `@:"Cache{...}"` using manager.
func BindCacheRefs(parent any, manager CacheManager) Error {
	if parent == nil || manager == nil {
		return NewCacheError(CacheConfigErrorName, "parent and cache manager must be non-nil")
	}
	rv := reflect.ValueOf(parent)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Struct {
		return NewCacheError(CacheConfigErrorName, "parent must be a non-nil pointer to struct")
	}
	elem := rv.Elem()
	rt := elem.Type()

	for i := range rt.NumField() {
		field := rt.Field(i)
		rawTag, ok := field.Tag.Lookup("@")
		if !ok {
			continue
		}
		spec, err := parseCacheRefTag(rawTag)
		if err != nil {
			return err
		}
		if !spec.matched {
			continue
		}
		fv := elem.Field(i)
		if !field.IsExported() {
			fv = UnprotectValue(fv)
		}
		binder, isBinder := fv.Addr().Interface().(cacheRefBinder)
		if !isBinder {
			continue
		}
		if spec.name == "" {
			spec.name = field.Name
		}
		if bindErr := binder.bindCache(manager, &spec); bindErr != nil {
			return bindErr
		}
	}
	return nil
}

type cacheRefSpec struct {
	name    string
	ttl     time.Duration
	tti     time.Duration
	hasTTL  bool
	hasTTI  bool
	l1Only  bool
	matched bool
}

func parseCacheRefTag(raw string) (cacheRefSpec, Error) {
	var spec cacheRefSpec
	for _, idx := range reCacheRefTag.FindAllStringSubmatchIndex(raw, -1) {
		name := raw[idx[2]:idx[3]]
		if !strings.EqualFold(name, "Cache") {
			continue
		}
		if idx[4] == -1 && idx[1] < len(raw) && raw[idx[1]] == '{' {
			return cacheRefSpec{}, NewCacheError(CacheTagErrorName, "unclosed brace in CacheRef tag", "tag", raw)
		}
		spec.matched = true
		body := ""
		if idx[4] != -1 {
			body = strings.TrimSpace(raw[idx[4]:idx[5]])
		}
		if body == "" {
			continue
		}
		for token := range strings.SplitSeq(body, ",") {
			token = strings.TrimSpace(token)
			if token == "" {
				continue
			}
			k, v, hasEq := strings.Cut(token, "=")
			if !hasEq {
				if token == "L1Only" {
					spec.l1Only = true
					continue
				}
				if spec.name == "" {
					spec.name = token
					continue
				}
				return cacheRefSpec{}, NewCacheError(CacheTagErrorName, "unknown CacheRef tag flag", "flag", token)
			}
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			switch k {
			case "Name":
				spec.name = v
			case "TTL":
				d, parseErr := time.ParseDuration(v)
				if parseErr != nil {
					return cacheRefSpec{}, NewCacheWrappedError(CacheTagErrorName, parseErr, "key", "TTL", "value", v)
				}
				spec.ttl = d
				spec.hasTTL = true
			case "TTI":
				d, parseErr := time.ParseDuration(v)
				if parseErr != nil {
					return cacheRefSpec{}, NewCacheWrappedError(CacheTagErrorName, parseErr, "key", "TTI", "value", v)
				}
				spec.tti = d
				spec.hasTTI = true
			case "L1Only":
				b, parseErr := strconv.ParseBool(v)
				if parseErr != nil {
					return cacheRefSpec{}, NewCacheWrappedError(CacheTagErrorName, parseErr, "key", "L1Only", "value", v)
				}
				spec.l1Only = b
			default:
				return cacheRefSpec{}, NewCacheError(CacheTagErrorName, "unknown CacheRef tag option", "option", k)
			}
		}
	}
	return spec, nil
}
