package olric

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	olriclib "github.com/olric-data/olric"
	olricconfig "github.com/olric-data/olric/config"
	"golang.org/x/sync/errgroup"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

const (
	maxOlricKeyLength   = 255
	olricHashPrefix     = "ol:sha256:"
	maxBatchConcurrency = 16
)

type olricGetResponse interface {
	Byte() ([]byte, error)
	Int64() (int64, error)
	TTL() int64
}

type olricDMap interface {
	Put(ctx context.Context, key string, value any, options ...olriclib.PutOption) error
	Get(ctx context.Context, key string) (olricGetResponse, error)
	Delete(ctx context.Context, keys ...string) (int, error)
	Incr(ctx context.Context, key string, delta int) (int, error)
	Close(ctx context.Context) error
}

type olricClient interface {
	NewDMap(name string, options ...olriclib.DMapOption) (olricDMap, error)
	NewPubSub(options ...olriclib.PubSubOption) (olricPubSubClient, error)
	Close(ctx context.Context) error
}

type olricEmbeddedNode struct {
	start             func() error
	shutdown          func(ctx context.Context) error
	newEmbeddedClient func() olricClient
	localAddr         string
}

type dmapAdapter struct {
	dm olriclib.DMap
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store methods
func (a dmapAdapter) Put(ctx context.Context, key string, value any, options ...olriclib.PutOption) error {
	return a.dm.Put(ctx, key, value, options...)
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors (including ErrKeyNotFound) for Store methods
func (a dmapAdapter) Get(ctx context.Context, key string) (olricGetResponse, error) {
	resp, err := a.dm.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store methods
func (a dmapAdapter) Delete(ctx context.Context, keys ...string) (int, error) {
	return a.dm.Delete(ctx, keys...)
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store methods
func (a dmapAdapter) Incr(ctx context.Context, key string, delta int) (int, error) {
	return a.dm.Incr(ctx, key, delta)
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store methods
func (a dmapAdapter) Close(ctx context.Context) error {
	return a.dm.Close(ctx)
}

type clientAdapter struct {
	client olriclib.Client
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store constructors
func (a clientAdapter) NewDMap(name string, options ...olriclib.DMapOption) (olricDMap, error) {
	dm, err := a.client.NewDMap(name, options...)
	if err != nil {
		return nil, err
	}
	return dmapAdapter{dm: dm}, nil
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by olricPubSub
func (a clientAdapter) NewPubSub(options ...olriclib.PubSubOption) (olricPubSubClient, error) {
	ps, err := a.client.NewPubSub(options...)
	if err != nil {
		return nil, err
	}
	return ps, nil
}

//nolint:wrapcheck // Internal adapter preserves raw Olric errors for wrapping by Store.Close
func (a clientAdapter) Close(ctx context.Context) error {
	return a.client.Close(ctx)
}

func wrapEmbeddedNode(db *olriclib.Olric, localAddr string) *olricEmbeddedNode {
	return &olricEmbeddedNode{
		start:    db.Start,
		shutdown: db.Shutdown,
		newEmbeddedClient: func() olricClient {
			return clientAdapter{client: db.NewEmbeddedClient()}
		},
		localAddr: localAddr,
	}
}

var (
	openClusterClient = func(addrs []string, opts ...olriclib.ClusterClientOption) (olriclib.Client, error) {
		return olriclib.NewClusterClient(addrs, opts...)
	}

	createEmbeddedDB = olriclib.New

	onStartTimeout func()

	newEmbeddedNode = func(cfg *olricconfig.Config) (*olricEmbeddedNode, error) {
		db, err := createEmbeddedDB(cfg)
		if err != nil {
			return nil, err
		}
		return wrapEmbeddedNode(db, net.JoinHostPort(cfg.BindAddr, strconv.Itoa(cfg.BindPort))), nil
	}
)

// Store implements [L2Store] and [NativePubSubProvider] backed by Olric (client-server or embedded mode).
type Store struct {
	client          olricClient
	dataDMap        olricDMap
	metaDMap        olricDMap
	embedded        *olricEmbeddedNode
	pubsub          *olricPubSub
	nowFunc         func() time.Time
	name            string
	shutdownTimeout time.Duration
	closeTimeout    time.Duration
}

var _ NativePubSubProvider = (*Store)(nil)

// NewClusterStore creates an Olric [L2Store] connected to an external Olric cluster.
func NewClusterStore(
	instance string,
	addrs []string,
	dmapName, metaDMapName string,
	opts ...olriclib.ClusterClientOption,
) (*Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	if len(addrs) == 0 {
		addrs = []string{net.JoinHostPort(defaultHost, strconv.Itoa(defaultPort))}
	}
	name := driverName + ":" + instance
	rawClient, err := openClusterClient(addrs, opts...)
	if err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", name)
	}
	cl := clientAdapter{client: rawClient}
	store, buildErr := newStoreFromInternalClient(name, cl, nil, dmapName, metaDMapName, "", defaultShutdownTimeout)
	if buildErr != nil {
		closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
		defer cancel()
		//nolint:errcheck // Best-effort close on failed DMap initialization
		_ = cl.Close(closeCtx)
		return nil, buildErr
	}
	return store, nil
}

// NewEmbeddedStore starts an in-process Olric member node and returns an [L2Store] backed by its EmbeddedClient.
func NewEmbeddedStore(
	instance string,
	cfg *olricconfig.Config,
	dmapName, metaDMapName string,
	startTimeout, shutdownTimeout time.Duration,
) (*Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	if cfg == nil {
		cfg = olricconfig.New(envLocal)
	}
	if startTimeout <= 0 {
		startTimeout = defaultStartTimeout
	}
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownTimeout
	}
	name := driverName + ":" + instance
	dataName, metaName := resolveDMapNames(dmapName, metaDMapName)
	if validErr := validateEmbeddedDMapConfig(cfg, dataName, metaName, name); validErr != nil {
		return nil, validErr
	}

	startedCh := make(chan struct{})
	var startedOnce sync.Once
	prevStarted := cfg.Started
	cfg.Started = func() {
		if prevStarted != nil {
			prevStarted()
		}
		startedOnce.Do(func() {
			close(startedCh)
		})
	}

	node, err := newEmbeddedNode(cfg)
	if err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", name)
	}

	startErrCh := make(chan error, 1)
	timer := time.NewTimer(startTimeout)
	defer timer.Stop()

	go func() {
		startErrCh <- node.start()
	}()

	select {
	case <-startedCh:
	case startErr := <-startErrCh:
		shutdownNode(node, shutdownTimeout)
		if startErr == nil {
			return nil, NewCacheError(CacheL2ErrorName, "olric embedded node stopped before becoming ready", "store", name)
		}
		return nil, NewCacheWrappedError(CacheL2ErrorName, startErr, "store", name)
	case <-timer.C:
		if onStartTimeout != nil {
			onStartTimeout()
		}
		cleanupTimedOutStart(node, startedCh, startErrCh, shutdownTimeout)
		return nil, NewCacheError(CacheL2ErrorName, "timed out waiting for olric embedded node to start", "store", name)
	}

	cl := node.newEmbeddedClient()
	store, buildErr := newStoreFromInternalClient(name, cl, node, dataName, metaName, node.localAddr, shutdownTimeout)
	if buildErr != nil {
		shutdownNode(node, shutdownTimeout)
		return nil, buildErr
	}
	return store, nil
}

// NewStoreWithClient wraps an existing [olriclib.Client] (ClusterClient or EmbeddedClient) as an [L2Store].
func NewStoreWithClient(instance string, client olriclib.Client, dmapName, metaDMapName string) (*Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	name := driverName + ":" + instance
	if client == nil {
		return nil, NewCacheError(CacheConfigErrorName, "olric client cannot be nil", "store", name)
	}
	return newStoreFromInternalClient(name, clientAdapter{client: client}, nil, dmapName, metaDMapName, "", defaultShutdownTimeout)
}

func resolveDMapNames(dmapName, metaDMapName string) (dataName, metaName string) {
	dataName = strings.TrimSpace(dmapName)
	if dataName == "" {
		dataName = defaultDMap
	}
	metaName = strings.TrimSpace(metaDMapName)
	if metaName == "" {
		metaName = dataName
	}
	return dataName, metaName
}

func effectiveDMapConfig(dmaps *olricconfig.DMaps, name string) olricconfig.DMap {
	if dmaps == nil {
		return olricconfig.DMap{}
	}
	eff := olricconfig.DMap{
		MaxIdleDuration: dmaps.MaxIdleDuration,
		TTLDuration:     dmaps.TTLDuration,
		MaxKeys:         dmaps.MaxKeys,
		MaxInuse:        dmaps.MaxInuse,
		EvictionPolicy:  dmaps.EvictionPolicy,
	}
	if custom, ok := dmaps.Custom[name]; ok {
		eff.MaxIdleDuration = custom.MaxIdleDuration
		eff.TTLDuration = custom.TTLDuration
		eff.MaxKeys = custom.MaxKeys
		eff.MaxInuse = custom.MaxInuse
		eff.EvictionPolicy = custom.EvictionPolicy
	}
	return eff
}

func validateEmbeddedDMapConfig(cfg *olricconfig.Config, dataDMap, metaDMap, storeName string) Error {
	dataEff := effectiveDMapConfig(cfg.DMaps, dataDMap)
	if dataEff.TTLDuration != 0 || dataEff.MaxIdleDuration != 0 {
		return NewCacheError(
			CacheConfigErrorName,
			"olric embedded data DMap must disable TTLDuration and MaxIdleDuration so Set(..., 0) preserves no-expiration semantics",
			"store", storeName,
			"dmap", dataDMap,
			"ttlDuration", dataEff.TTLDuration,
			"maxIdleDuration", dataEff.MaxIdleDuration,
		)
	}

	metaEff := effectiveDMapConfig(cfg.DMaps, metaDMap)
	if metaEff.TTLDuration != 0 || metaEff.MaxIdleDuration != 0 {
		return NewCacheError(
			CacheConfigErrorName,
			"olric embedded metadata DMap must disable TTLDuration and MaxIdleDuration so generation counters never expire",
			"store", storeName,
			"metaDmap", metaDMap,
		)
	}
	evictionPolicy := strings.ToUpper(strings.TrimSpace(string(metaEff.EvictionPolicy)))
	if metaEff.MaxKeys > 0 || metaEff.MaxInuse > 0 || (evictionPolicy != "" && evictionPolicy != "NONE") {
		return NewCacheError(
			CacheConfigErrorName,
			"olric embedded metadata DMap must disable eviction (EvictionPolicy, MaxKeys, MaxInuse) so generation counters are never evicted",
			"store", storeName,
			"metaDmap", metaDMap,
		)
	}
	return nil
}

func newStoreFromInternalClient(
	name string,
	cl olricClient,
	embedded *olricEmbeddedNode,
	dmapName, metaDMapName, pubSubAddr string,
	shutdownTimeout time.Duration,
) (*Store, Error) {
	dataName, metaName := resolveDMapNames(dmapName, metaDMapName)

	dataDM, err := cl.NewDMap(dataName)
	if err != nil {
		return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", name, "dmap", dataName)
	}

	metaDM := dataDM
	if metaName != dataName {
		metaDM, err = cl.NewDMap(metaName)
		if err != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), defaultCloseTimeout)
			defer cancel()
			//nolint:errcheck // Best-effort cleanup of data DMap on meta DMap init error
			_ = dataDM.Close(closeCtx)
			return nil, NewCacheWrappedError(CacheL2ErrorName, err, "store", name, "dmap", metaName)
		}
	}

	var psOpts []olriclib.PubSubOption
	if pubSubAddr != "" {
		psOpts = append(psOpts, olriclib.ToAddress(pubSubAddr))
	}

	return &Store{
		name:            name,
		client:          cl,
		dataDMap:        dataDM,
		metaDMap:        metaDM,
		embedded:        embedded,
		pubsub:          newOlricPubSub(name, cl, psOpts...),
		nowFunc:         time.Now,
		shutdownTimeout: shutdownTimeout,
		closeTimeout:    defaultCloseTimeout,
	}, nil
}

func shutdownNode(node *olricEmbeddedNode, timeout time.Duration) {
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	//nolint:errcheck // Best-effort shutdown during startup failure cleanup
	_ = node.shutdown(ctx)
}

func waitForStartExit(startErrCh <-chan error, timeout time.Duration) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-startErrCh: //nolint:errcheck // Caller already timed out; only waiting for Start goroutine exit
	case <-timer.C:
	}
}

func cleanupTimedOutStart(
	node *olricEmbeddedNode,
	startedCh <-chan struct{},
	startErrCh <-chan error,
	timeout time.Duration,
) {
	if timeout <= 0 {
		timeout = defaultShutdownTimeout
	}
	waitTimer := time.NewTimer(timeout)
	defer waitTimer.Stop()
	select {
	case <-startedCh:
		// Node finished starting after timeout; Shutdown can now close its initialized listener cleanly.
		shutdownNode(node, timeout)
		waitForStartExit(startErrCh, timeout)
	case <-startErrCh: //nolint:errcheck // Caller already timed out; Start exited and still requires Shutdown cleanup
		// Start already exited; still run Shutdown per Olric's Start() contract.
		shutdownNode(node, timeout)
	case <-waitTimer.C:
		// Start remained blocked past timeout; trigger Shutdown to abort any stuck join or listener.
		shutdownNode(node, timeout)
		waitForStartExit(startErrCh, timeout)
	}
}

func (s *Store) now() time.Time {
	if s.nowFunc != nil {
		return s.nowFunc()
	}
	return time.Now()
}

// Name returns the backend identifier (e.g. "olric:primary").
func (s *Store) Name() string { return s.name }

// PubSub returns the native Olric PUBLISH / SUBSCRIBE [messaging.PubSub] backed by this store's client.
func (s *Store) PubSub() messaging.PubSub {
	return s.pubsub
}

// Get fetches a single entry and its remaining TTL from Olric.
func (s *Store) Get(ctx context.Context, key string) (Optional[L2Entry], Error) {
	resp, err := s.dataDMap.Get(ctx, encodeOlricKey(key))
	if err != nil {
		if errors.Is(err, olriclib.ErrKeyNotFound) {
			return OptionalEmpty[L2Entry](), nil
		}
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	entry, ok, decodeErr := entryFromResponse(resp, s.now())
	if decodeErr != nil {
		return OptionalEmpty[L2Entry](), NewCacheWrappedError(CacheL2ErrorName, decodeErr, "store", s.name, "key", key)
	}
	if !ok {
		return OptionalEmpty[L2Entry](), nil
	}
	return OptionalOf(entry), nil
}

// GetMany fetches multiple entries concurrently using bounded parallelism.
func (s *Store) GetMany(ctx context.Context, keys []string) (map[string]L2Entry, Error) {
	out := make(map[string]L2Entry, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	if len(keys) == 1 {
		opt, err := s.Get(ctx, keys[0])
		if err != nil {
			return nil, err
		}
		if entry, ok := opt.Get(); ok {
			out[keys[0]] = entry
		}
		return out, nil
	}

	var (
		mu       sync.Mutex
		firstErr Error
		errOnce  sync.Once
	)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(maxBatchConcurrency)

	for _, k := range keys {
		g.Go(func() error {
			opt, err := s.Get(gctx, k)
			if err != nil {
				errOnce.Do(func() { firstErr = err })
				return err
			}
			if entry, ok := opt.Get(); ok {
				mu.Lock()
				out[k] = entry
				mu.Unlock()
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, firstErr
	}
	return out, nil
}

// Set stores a value in Olric with the given TTL (0 means no expiration).
func (s *Store) Set(ctx context.Context, key string, value []byte, ttl time.Duration) Error {
	wk := encodeOlricKey(key)
	var err error
	if ttl > 0 {
		err = s.dataDMap.Put(ctx, wk, value, olriclib.PX(pxTTL(ttl)))
	} else {
		err = s.dataDMap.Put(ctx, wk, value)
	}
	if err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return nil
}

// SetMany stores multiple entries concurrently using bounded parallelism.
func (s *Store) SetMany(ctx context.Context, entries map[string][]byte, ttl time.Duration) Error {
	if len(entries) == 0 {
		return nil
	}
	if len(entries) == 1 {
		for k, v := range entries {
			return s.Set(ctx, k, v, ttl)
		}
	}

	var (
		firstErr Error
		errOnce  sync.Once
	)
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(maxBatchConcurrency)

	for k, v := range entries {
		g.Go(func() error {
			if err := s.Set(gctx, k, v, ttl); err != nil {
				errOnce.Do(func() { firstErr = err })
				return err
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return firstErr
	}
	return nil
}

// Delete removes one or more keys from Olric in a single variadic call.
func (s *Store) Delete(ctx context.Context, keys ...string) Error {
	if len(keys) == 0 {
		return nil
	}
	wireKeys := make([]string, len(keys))
	for i, k := range keys {
		wireKeys[i] = encodeOlricKey(k)
	}
	if _, err := s.dataDMap.Delete(ctx, wireKeys...); err != nil {
		return NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
	}
	return nil
}

// GetGeneration returns the current namespace generation counter (0 if absent).
func (s *Store) GetGeneration(ctx context.Context, key string) (uint64, Error) {
	resp, err := s.metaDMap.Get(ctx, encodeOlricKey(key))
	if err != nil {
		if errors.Is(err, olriclib.ErrKeyNotFound) {
			return 0, nil
		}
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	val, parseErr := resp.Int64()
	if parseErr != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, parseErr, "store", s.name, "key", key)
	}
	if val < 0 {
		return 0, NewCacheError(CacheL2ErrorName, "negative generation counter in olric", "store", s.name, "key", key)
	}
	return uint64(val), nil
}

// BumpGeneration atomically increments and returns the namespace generation counter.
func (s *Store) BumpGeneration(ctx context.Context, key string) (uint64, Error) {
	val, err := s.metaDMap.Incr(ctx, encodeOlricKey(key), 1)
	if err != nil {
		return 0, NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name, "key", key)
	}
	return uint64(max(val, 0)), nil
}

// Close releases active Pub/Sub subscriptions, DMap handles, client connections, and any embedded node.
func (s *Store) Close() Error {
	if s.pubsub != nil {
		//nolint:errcheck // Best-effort unsubscribe before closing client/node
		_ = s.pubsub.Close()
	}

	closeTimeout := s.closeTimeout
	if closeTimeout <= 0 {
		closeTimeout = defaultCloseTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), closeTimeout)
	defer cancel()

	var firstErr Error
	recordErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = NewCacheWrappedError(CacheL2ErrorName, err, "store", s.name)
		}
	}

	recordErr(s.dataDMap.Close(ctx))
	if s.metaDMap != nil && s.metaDMap != s.dataDMap {
		recordErr(s.metaDMap.Close(ctx))
	}
	recordErr(s.client.Close(ctx))

	if s.embedded != nil {
		shutdownTimeout := s.shutdownTimeout
		if shutdownTimeout <= 0 {
			shutdownTimeout = defaultShutdownTimeout
		}
		shutCtx, shutCancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer shutCancel()
		recordErr(s.embedded.shutdown(shutCtx))
	}
	return firstErr
}

func encodeOlricKey(key string) string {
	if key != "" && len(key) <= maxOlricKeyLength && !strings.HasPrefix(key, olricHashPrefix) {
		return key
	}
	sum := sha256.Sum256([]byte(key))
	return olricHashPrefix + hex.EncodeToString(sum[:])
}

func pxTTL(ttl time.Duration) time.Duration {
	if ttl > 0 && ttl < time.Millisecond {
		return time.Millisecond
	}
	return ttl
}

func entryFromResponse(resp olricGetResponse, now time.Time) (L2Entry, bool, error) {
	val, err := resp.Byte()
	if err != nil {
		return L2Entry{}, false, err
	}
	entry := L2Entry{Value: val}
	ttlMs := resp.TTL()
	if ttlMs == 0 {
		return entry, true, nil
	}
	if ttlMs < 0 {
		return L2Entry{}, false, nil
	}
	remaining := time.UnixMilli(ttlMs).Sub(now)
	if remaining <= 0 {
		return L2Entry{}, false, nil
	}
	entry.TTL = remaining
	entry.HasTTL = true
	return entry, true, nil
}

type olricStoreEngine struct {
	props            *OlricConfigurationProperties
	override         Optional[OlricConfigOverride]
	embeddedOverride Optional[OlricEmbeddedConfigOverride]
	tlsProvider      Optional[OlricTLSConfigProvider]
}

func (e *olricStoreEngine) Store(instance string) (L2Store, Error) {
	if instance == "" {
		instance = defaultInstance
	}
	cfg := e.props.configFor(instance)
	mode, err := cfg.validate()
	if err != nil {
		return nil, err
	}

	if mode == ModeEmbedded {
		embCfg, embErr := cfg.toEmbeddedConfig()
		if embErr != nil {
			return nil, embErr
		}
		if tp, ok := e.tlsProvider.Get(); ok {
			if tlsCfg := tp.OlricTLSConfig(instance); tlsCfg != nil {
				embCfg.Client.TLSConfig = tlsCfg
			}
		}
		if ov, ok := e.override.Get(); ok {
			ov.OlricConfigOverride(instance, embCfg.Client)
		}
		if eov, ok := e.embeddedOverride.Get(); ok {
			eov.OlricEmbeddedConfigOverride(instance, embCfg)
		}
		return NewEmbeddedStore(
			instance,
			embCfg,
			cfg.resolvedDMap(),
			cfg.resolvedMetaDMap(),
			cfg.resolvedStartTimeout(),
			cfg.resolvedShutdownTimeout(),
		)
	}

	clientCfg := cfg.toClientConfig()
	if tp, ok := e.tlsProvider.Get(); ok {
		if tlsCfg := tp.OlricTLSConfig(instance); tlsCfg != nil {
			clientCfg.TLSConfig = tlsCfg
		}
	}
	if ov, ok := e.override.Get(); ok {
		ov.OlricConfigOverride(instance, clientCfg)
	}
	return NewClusterStore(
		instance,
		cfg.resolvedAddrs(),
		cfg.resolvedDMap(),
		cfg.resolvedMetaDMap(),
		cfg.clusterClientOptions(clientCfg)...,
	)
}

// OlricAutoConfig registers the `olric` [L2StoreEngine] Beam in the Rays container.
type OlricAutoConfig struct {
	Configuration

	props            *OlricConfigurationProperties         `@:"Inject"`
	override         Optional[OlricConfigOverride]         `@:"Inject"`
	embeddedOverride Optional[OlricEmbeddedConfigOverride] `@:"Inject"`
	tlsProvider      Optional[OlricTLSConfigProvider]      `@:"Inject"`
}

var _, _ = any(&OlricAutoConfig{}).(Stereotype)

// Olric registers the qualified `olric` [L2StoreEngine] after validating configured instances.
func (a *OlricAutoConfig) Olric(_ struct {
	Qualifier `Name:"olric"`
},
) (L2StoreEngine, Error) {
	if err := a.props.validate(); err != nil {
		return nil, err
	}
	return &olricStoreEngine{
		props:            a.props,
		override:         a.override,
		embeddedOverride: a.embeddedOverride,
		tlsProvider:      a.tlsProvider,
	}, nil
}
