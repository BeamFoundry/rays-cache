package cache

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/BeamFoundry/rays-cache/pkg/codec"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	defaultL2Instance         = "primary"
	defaultInvalidationBroker = "default"
	invalidationTopicSuffix   = ":invalidation"
)

// ManagerOption configures optional dependencies on [DefaultCacheManager].
type ManagerOption func(*DefaultCacheManager)

// WithMessagingProvider attaches a Rays [messaging.MessagingProvider] used to resolve
// [MessagingInvalidationBus] instances for caches using MESSAGING or AUTO fallback mode.
func WithMessagingProvider(provider messaging.MessagingProvider) ManagerOption {
	return func(m *DefaultCacheManager) {
		if provider != nil {
			m.messagingProvider = OptionalOf(provider)
		}
	}
}

// ManagerConfig holds the top-level settings for [DefaultCacheManager].
type ManagerConfig struct {
	NamedConfigs map[string]CacheConfig
	InstanceID   string
	KeyPrefix    string
	Defaults     CacheConfig
}

type enrolledInvalidationBus struct {
	InvalidationBus
}

type managedBusKey struct {
	transport any
	topic     string
}

type pendingManagedBus struct {
	bus  InvalidationBus
	err  Error
	done chan struct{}
}

// DefaultCacheManager is the standard [CacheManager] implementation wired by Rays autoconfig
// or constructed directly with [NewCacheManager].
type DefaultCacheManager struct {
	Manager
	invalidationBus   Optional[InvalidationBus]
	messagingProvider Optional[messaging.MessagingProvider]
	clock             Clock
	logger            Logging
	closeCtx          context.Context //nolint:containedctx // Lifecycle context canceled by Close to abort in-flight Subscribe calls
	closeCancel       context.CancelFunc
	caches            map[string]UntypedCache
	namedConfigs      map[string]CacheConfig
	l2Engines         map[string]L2StoreEngine
	l2Stores          map[string]L2Store
	managedBuses      map[managedBusKey]InvalidationBus
	pendingBuses      map[managedBusKey]*pendingManagedBus
	unkeyedBuses      []InvalidationBus
	instanceID        string
	keyPrefix         string
	listeners         []CacheEventListener
	defaults          CacheConfig
	mu                sync.RWMutex
	busMu             sync.Mutex
	closed            bool
}

// NewCacheManager constructs a [DefaultCacheManager] with the provided configuration and dependencies.
func NewCacheManager(
	cfg *ManagerConfig,
	l2Engines map[string]L2StoreEngine,
	listeners []CacheEventListener,
	bus Optional[InvalidationBus],
	clock Clock,
	logger Logging,
	opts ...ManagerOption,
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
	if rawBus, ok := bus.Get(); ok && rawBus != nil {
		bus = OptionalOf[InvalidationBus](&enrolledInvalidationBus{InvalidationBus: rawBus})
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	mgr := &DefaultCacheManager{
		defaults:        defaults,
		namedConfigs:    named,
		caches:          make(map[string]UntypedCache),
		l2Engines:       engines,
		l2Stores:        make(map[string]L2Store),
		managedBuses:    make(map[managedBusKey]InvalidationBus),
		pendingBuses:    make(map[managedBusKey]*pendingManagedBus),
		listeners:       append([]CacheEventListener(nil), listeners...),
		invalidationBus: bus,
		clock:           clock,
		logger:          logger,
		closeCtx:        closeCtx,
		closeCancel:     closeCancel,
		instanceID:      instanceID,
		keyPrefix:       keyPrefix,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(mgr)
		}
	}
	return mgr
}

// SubscribeInvalidation subscribes the manager to its configured [InvalidationBus], if present.
func (m *DefaultCacheManager) SubscribeInvalidation() Error {
	bus, ok := m.invalidationBus.Get()
	if !ok {
		return nil
	}
	return bus.Subscribe(func(ctx context.Context, event *InvalidationEvent) Error {
		return m.applyRemoteInvalidationFrom(ctx, bus, event)
	})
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

// ResolveInvalidationBus resolves the effective [InvalidationBus] for a cache based on its
// [InvalidationConfig.Mode] (AUTO, NATIVE, MESSAGING, NONE), optional L2 store, and
// Rays [messaging.MessagingProvider]. Managed [MessagingInvalidationBus] instances are
// deduplicated per (transport, topic) and subscribed once to [DefaultCacheManager.ApplyRemoteInvalidation].
func (m *DefaultCacheManager) ResolveInvalidationBus(
	cfg *CacheConfig,
	keyPrefix string,
	l2Store Optional[L2Store],
) (Optional[InvalidationBus], Error) {
	if cfg == nil {
		def := m.defaults
		cfg = &def
	}
	mode := cfg.Invalidation.Mode
	if mode == InvalidationModes.NONE {
		return OptionalEmpty[InvalidationBus](), nil
	}

	topic := strings.TrimSpace(cfg.Invalidation.Topic)
	if topic == "" {
		pfx := strings.TrimSpace(keyPrefix)
		if pfx == "" {
			pfx = m.keyPrefix
		}
		topic = pfx + invalidationTopicSuffix
	}

	switch mode {
	case InvalidationModes.NATIVE:
		store, hasStore := l2Store.Get()
		if !hasStore {
			return OptionalEmpty[InvalidationBus](), NewCacheError(
				CacheConfigErrorName,
				"native invalidation mode requires an L2 store",
			)
		}
		nativeProvider, hasNative := store.(NativePubSubProvider)
		if !hasNative {
			return OptionalEmpty[InvalidationBus](), NewCacheError(
				CacheConfigErrorName,
				"L2 store does not support native Pub/Sub invalidation",
				"store", store.Name(),
			)
		}
		return m.getOrCreateManagedBus("native:"+store.Name(), topic, nativeProvider.PubSub(), cfg.FailMode)

	case InvalidationModes.MESSAGING:
		mp, hasMP := m.messagingProvider.Get()
		if !hasMP {
			return OptionalEmpty[InvalidationBus](), NewCacheError(
				CacheConfigErrorName,
				"messaging invalidation mode requires a Rays MessagingProvider",
			)
		}
		broker := strings.TrimSpace(cfg.Invalidation.Broker)
		if broker == "" {
			broker = defaultInvalidationBroker
		}
		ps, err := mp.Provide(broker)
		if err != nil {
			return OptionalEmpty[InvalidationBus](), err
		}
		return m.getOrCreateManagedBus("messaging:"+broker, topic, ps, cfg.FailMode)

	default: // AUTO
		if bus, ok := m.invalidationBus.Get(); ok {
			return OptionalOf(bus), nil
		}
		if store, hasStore := l2Store.Get(); hasStore {
			if nativeProvider, hasNative := store.(NativePubSubProvider); hasNative {
				return m.getOrCreateManagedBus("native:"+store.Name(), topic, nativeProvider.PubSub(), cfg.FailMode)
			}
		}
		if mp, hasMP := m.messagingProvider.Get(); hasMP {
			broker := strings.TrimSpace(cfg.Invalidation.Broker)
			if broker == "" {
				broker = defaultInvalidationBroker
			}
			ps, err := mp.Provide(broker)
			if err != nil {
				return OptionalEmpty[InvalidationBus](), err
			}
			return m.getOrCreateManagedBus("messaging:"+broker, topic, ps, cfg.FailMode)
		}
		return OptionalEmpty[InvalidationBus](), nil
	}
}

func (m *DefaultCacheManager) getOrCreateManagedBus(
	transportKey string,
	topic string,
	ps messaging.PubSub,
	failMode FailMode,
) (Optional[InvalidationBus], Error) {
	bus, err := NewMessagingInvalidationBus(
		ps,
		topic,
		WithBusInstanceID(m.instanceID),
		WithBusLogger(m.logger),
		WithBusContext(m.closeCtx),
	)
	if err != nil {
		return OptionalEmpty[InvalidationBus](), err
	}

	comparableTransport := reflect.ValueOf(ps).Comparable()
	key := managedBusKey{transport: ps, topic: topic}

	var pending *pendingManagedBus
	m.busMu.Lock()
	m.mu.RLock()
	closed := m.closed
	m.mu.RUnlock()
	if closed {
		m.busMu.Unlock()
		return OptionalEmpty[InvalidationBus](), NewCacheError(CacheClosedErrorName, "cache manager is closed")
	}

	if comparableTransport {
		if existing, ok := m.managedBuses[key]; ok {
			m.busMu.Unlock()
			return OptionalOf(existing), nil
		}
		if inflight, ok := m.pendingBuses[key]; ok {
			m.busMu.Unlock()
			select {
			case <-inflight.done:
			case <-m.closeCtx.Done():
				return OptionalEmpty[InvalidationBus](), NewCacheError(CacheClosedErrorName, "cache manager is closed")
			}
			if inflight.err != nil {
				if inflight.err.Name() == CacheClosedErrorName || failMode == FailModes.FAIL_CLOSED {
					return OptionalEmpty[InvalidationBus](), inflight.err
				}
				return OptionalEmpty[InvalidationBus](), nil
			}
			return OptionalOf(inflight.bus), nil
		}
		pending = &pendingManagedBus{done: make(chan struct{})}
		m.pendingBuses[key] = pending
	}
	m.busMu.Unlock()

	finishPending := func(resolved InvalidationBus, resErr Error) {
		if pending != nil {
			pending.bus = resolved
			pending.err = resErr
			delete(m.pendingBuses, key)
			close(pending.done)
		}
	}

	// Subscribe WITHOUT holding m.busMu so slow/stalled brokers never block shutdown or other topics.
	subErr := bus.Subscribe(func(ctx context.Context, event *InvalidationEvent) Error {
		return m.applyRemoteInvalidationFrom(ctx, bus, event)
	})
	if subErr != nil {
		//nolint:errcheck // Best-effort cleanup of failed subscription
		_ = bus.Close()
		m.busMu.Lock()
		m.mu.RLock()
		closedNow := m.closed
		m.mu.RUnlock()
		if closedNow {
			closedErr := NewCacheError(CacheClosedErrorName, "cache manager is closed")
			finishPending(nil, closedErr)
			m.busMu.Unlock()
			return OptionalEmpty[InvalidationBus](), closedErr
		}
		finishPending(nil, subErr)
		m.busMu.Unlock()
		if failMode == FailModes.FAIL_CLOSED {
			return OptionalEmpty[InvalidationBus](), subErr
		}
		if m.logger != nil {
			m.logger.WarnContext(
				context.Background(),
				"Failed to subscribe cache invalidation bus; continuing without cross-instance invalidation",
				"transport", transportKey,
				"topic", topic,
				"error", subErr.Error(),
			)
		}
		return OptionalEmpty[InvalidationBus](), nil
	}

	m.busMu.Lock()
	m.mu.RLock()
	closed = m.closed
	m.mu.RUnlock()
	if closed {
		closedErr := NewCacheError(CacheClosedErrorName, "cache manager is closed")
		finishPending(nil, closedErr)
		m.busMu.Unlock()
		//nolint:errcheck // Best-effort cleanup when manager closed concurrently during Subscribe
		_ = bus.Close()
		return OptionalEmpty[InvalidationBus](), closedErr
	}
	if comparableTransport {
		m.managedBuses[key] = bus
	} else {
		m.unkeyedBuses = append(m.unkeyedBuses, bus)
	}
	finishPending(bus, nil)
	m.busMu.Unlock()
	return OptionalOf[InvalidationBus](bus), nil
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
	return m.applyRemoteInvalidationFrom(ctx, nil, event)
}

func (m *DefaultCacheManager) applyRemoteInvalidationFrom(
	ctx context.Context,
	sourceBus InvalidationBus,
	event *InvalidationEvent,
) Error {
	if event == nil || (event.InstanceID != "" && event.InstanceID == m.instanceID) {
		return nil
	}
	if event.CacheName != "" {
		if c, ok := m.Lookup(event.CacheName).Get(); ok && cacheMatchesSourceBus(c, sourceBus) {
			return c.ApplyRemoteInvalidation(ctx, event)
		}
		return nil
	}
	m.mu.RLock()
	list := make([]UntypedCache, 0, len(m.caches))
	for _, c := range m.caches {
		if cacheMatchesSourceBus(c, sourceBus) {
			list = append(list, c)
		}
	}
	m.mu.RUnlock()
	for _, c := range list {
		if err := c.ApplyRemoteInvalidation(ctx, event); err != nil {
			return err
		}
	}
	return nil
}

func cacheMatchesSourceBus(c UntypedCache, sourceBus InvalidationBus) bool {
	if sourceBus == nil {
		return true
	}
	aware, ok := c.(InvalidationBusAware)
	if !ok {
		return false
	}
	targetBus := aware.InvalidationBus()
	if targetBus == nil {
		return false
	}
	if equalBusValues(targetBus, sourceBus) {
		return true
	}
	if wrapped, isWrapped := sourceBus.(*enrolledInvalidationBus); isWrapped {
		return equalBusValues(targetBus, wrapped.InvalidationBus)
	}
	return false
}

func equalBusValues(a, b InvalidationBus) bool {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	return va.IsValid() && vb.IsValid() && va.Type() == vb.Type() && va.Comparable() && vb.Comparable() && a == b
}

func (m *DefaultCacheManager) Close() Error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	m.closeCancel()
	caches := make([]UntypedCache, 0, len(m.caches))
	for _, c := range m.caches {
		caches = append(caches, c)
	}
	stores := make([]L2Store, 0, len(m.l2Stores))
	for _, s := range m.l2Stores {
		stores = append(stores, s)
	}
	m.mu.Unlock()

	m.busMu.Lock()
	buses := make([]InvalidationBus, 0, len(m.managedBuses)+len(m.unkeyedBuses))
	for _, b := range m.managedBuses {
		buses = append(buses, b)
	}
	buses = append(buses, m.unkeyedBuses...)
	m.managedBuses = nil
	m.unkeyedBuses = nil
	m.busMu.Unlock()

	var firstErr Error
	for _, c := range caches {
		if err := c.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, b := range buses {
		if err := b.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if customBus, ok := m.invalidationBus.Get(); ok {
		if err := customBus.Close(); err != nil && firstErr == nil {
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
	o.KeyPrefix = manager.KeyPrefix()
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

	resolvedOpts := make([]CacheOption[K, V], 0, len(opts)+9)
	resolvedOpts = append(resolvedOpts,
		WithConfig[K, V](cfg),
		WithInstanceID[K, V](manager.InstanceID()),
		WithKeyPrefix[K, V](manager.KeyPrefix()),
		WithClock[K, V](manager.Clock()),
		WithLogger[K, V](manager.Logger()),
		WithEventListeners[K, V](manager.EventListeners()...),
	)
	if o.Codec == nil {
		c, err := manager.ResolveCodec(cfg.Codec, cfg.Compression)
		if err != nil {
			return nil, err
		}
		resolvedOpts = append(resolvedOpts, WithCodec[K, V](c))
	}
	var resolvedL2 Optional[L2Store]
	if !o.DisableL2 && o.L2Store == nil && cfg.L2.Provider != "" {
		l2Opt, err := manager.ResolveL2(cfg.L2.Provider)
		if err != nil {
			return nil, err
		}
		resolvedL2 = l2Opt
		if store, ok := resolvedL2.Get(); ok {
			resolvedOpts = append(resolvedOpts, WithL2Store[K, V](store))
		}
	} else if !o.DisableL2 && o.L2Store != nil {
		resolvedL2 = OptionalOf(o.L2Store)
	}
	if o.InvalidationBus == nil {
		effectivePrefix := strings.TrimSpace(o.KeyPrefix)
		if effectivePrefix == "" {
			effectivePrefix = defaultKeyPrefix
		}
		busOpt, err := manager.ResolveInvalidationBus(&cfg, effectivePrefix, resolvedL2)
		if err != nil {
			return nil, err
		}
		if bus, ok := busOpt.Get(); ok {
			resolvedOpts = append(resolvedOpts, WithInvalidationBus[K, V](bus))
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
// using `@:"Cache{Name=users}"` (or `@:"Cache"` to default to the field name) and bound automatically via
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
// with `@:"Cache{...}"` using manager. All field tags are parsed and validated via Rays
// [DefaultTypeCache.BindMember] before any cache is resolved or bound, so a malformed tag on any
// field leaves parent and manager untouched.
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

	type pendingCacheRef struct {
		binder cacheRefBinder
		spec   cacheRefSpec
	}
	var pending []pendingCacheRef

	for i := range rt.NumField() {
		field := rt.Field(i)
		atTag, ok := field.Tag.Lookup("@")
		if !ok {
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
		if caseErr := rejectCaseVariantCacheDirective(atTag, field.Name); caseErr != nil {
			return caseErr
		}
		var tagSpec cacheRefTagSpec
		matched, err := DefaultTypeCache.BindMember(&field, "Cache", &tagSpec)
		if err != nil {
			return NewCacheWrappedError(CacheTagErrorName, err, "field", field.Name)
		}
		if !matched {
			continue
		}
		spec := cacheRefSpec{
			name:   strings.TrimSpace(tagSpec.Name),
			l1Only: tagSpec.L1Only,
		}
		if spec.name == "" {
			spec.name = field.Name
		}
		if tagSpec.TTL != nil {
			spec.ttl = *tagSpec.TTL
			spec.hasTTL = true
		}
		if tagSpec.TTI != nil {
			spec.tti = *tagSpec.TTI
			spec.hasTTI = true
		}
		pending = append(pending, pendingCacheRef{binder: binder, spec: spec})
	}

	for i := range pending {
		if bindErr := pending[i].binder.bindCache(manager, &pending[i].spec); bindErr != nil {
			return bindErr
		}
	}
	return nil
}

type cacheRefTagSpec struct {
	TTL    *time.Duration `config:"ttl" validate:"omitempty,gte=0"`
	TTI    *time.Duration `config:"tti" validate:"omitempty,gte=0"`
	Name   string         `config:"name"`
	L1Only bool           `config:"l1Only"`
}

type cacheRefSpec struct {
	name   string
	ttl    time.Duration
	tti    time.Duration
	hasTTL bool
	hasTTI bool
	l1Only bool
}

func rejectCaseVariantCacheDirective(atTag, fieldName string) Error {
	annos, err := ParseAtTagRaw(atTag)
	if err != nil {
		return NewCacheWrappedError(CacheTagErrorName, err, "field", fieldName)
	}
	for _, ann := range annos {
		if strings.EqualFold(ann.Name, "Cache") && ann.Name != "Cache" {
			return NewCacheError(
				CacheTagErrorName,
				"invalid Cache directive casing; expected exact PascalCase \"Cache\"",
				"field", fieldName,
				"directive", ann.Name,
			)
		}
	}
	return nil
}
