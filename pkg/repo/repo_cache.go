package repo

import (
	"context"
	"reflect"
	"strings"
	"sync"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// IDExtractor extracts the primary key K from an entity pointer *T.
type IDExtractor[T any, K comparable] func(entity *T) (K, bool)

// RepositoryCache coordinates entity-by-ID caching, derived query caching, write-triggered region
// invalidation, and Rays transaction awareness for any [T, K] repository (such as rays-orm or rays-data-mongo).
type RepositoryCache[T any, K comparable] struct {
	manager      CacheManager
	txManager    TransactionManager
	txProvider   *CacheTransactionProvider
	entityCache  Cache[K, *T]
	queryCaches  map[string]Cache[string, any]
	idExtractor  IDExtractor[T, K]
	meta         RepoMetadata
	queryCacheMu sync.RWMutex
}

// NewRepositoryCache inspects parentType for the embedded [Cacheable] marker and, when enabled,
// initializes the entity and default query caches via manager.
// Returns (nil, nil) if manager is nil or parentType does not embed [Cacheable].
func NewRepositoryCache[T any, K comparable](
	parentType reflect.Type,
	manager CacheManager,
	txManager TransactionManager,
	idExtractor IDExtractor[T, K],
) (*RepositoryCache[T, K], Error) {
	if manager == nil {
		//nolint:nilnil // Caching is intentionally optional when no CacheManager is provided
		return nil, nil
	}
	defaultName := defaultRepoCacheName[T]()
	meta, err := ParseRepoMetadata(parentType, defaultName)
	if err != nil {
		return nil, err
	}
	if !meta.Enabled {
		//nolint:nilnil // Repository does not embed Cacheable; nil RepositoryCache signals uncached repository
		return nil, nil
	}

	entityBase := manager.ConfigFor(meta.Name)
	entityCfg := buildEntityConfig(&entityBase, &meta)
	entityOpts := []CacheOption[K, *T]{WithConfig[K, *T](entityCfg)}
	if meta.L1Only {
		entityOpts = append(entityOpts, WithDisableL2[K, *T]())
	}
	entityCache, err := cache.GetCache[K, *T](manager, meta.Name, entityOpts...)
	if err != nil {
		return nil, err
	}

	queryBase := manager.ConfigFor(meta.QueryRegion)
	queryCfg := buildQueryConfig(&queryBase, &meta, &FieldCacheMetadata{})
	queryOpts := []CacheOption[string, any]{WithConfig[string, any](queryCfg)}
	if meta.L1Only {
		queryOpts = append(queryOpts, WithDisableL2[string, any]())
	}
	defaultQueryCache, err := cache.GetCache[string, any](manager, meta.QueryRegion, queryOpts...)
	if err != nil {
		return nil, err
	}

	rc := &RepositoryCache[T, K]{
		manager:     manager,
		txManager:   txManager,
		txProvider:  NewCacheTransactionProvider(txManager),
		entityCache: entityCache,
		queryCaches: map[string]Cache[string, any]{
			meta.QueryRegion: defaultQueryCache,
		},
		idExtractor: idExtractor,
		meta:        meta,
	}
	if manager.Logger() != nil {
		rc.txProvider.SetErrorHandler(func(ctx context.Context, cacheErr Error) {
			rc.logCacheError(ctx, "Deferred transaction cache synchronization failed", cacheErr)
		})
	}
	return rc, nil
}

// Metadata returns the parsed [RepoMetadata] for this repository.
func (r *RepositoryCache[T, K]) Metadata() RepoMetadata {
	return r.meta
}

// EntityCache returns the underlying typed entity cache keyed by K.
func (r *RepositoryCache[T, K]) EntityCache() Cache[K, *T] {
	return r.entityCache
}

// FindById looks up id in the entity cache (bypassing during active transactions) and loads via loader on miss.
func (r *RepositoryCache[T, K]) FindById(id K, loader func() Optional[*T]) Optional[*T] {
	if r.txProvider.ShouldBypassRead(r.meta.TxAware) {
		return loader()
	}
	ctx := r.currentContext()
	val, err := r.entityCache.GetOrLoad(ctx, id, func(_ context.Context) (Optional[*T], Error) {
		return loader(), nil
	})
	if err != nil {
		return loader()
	}
	return val
}

// ExistsById checks the entity cache first (bypassing during active transactions) before delegating to loader.
func (r *RepositoryCache[T, K]) ExistsById(id K, loader func() (bool, Error)) (bool, Error) {
	if r.txProvider.ShouldBypassRead(r.meta.TxAware) {
		return loader()
	}
	ctx := r.currentContext()
	if opt, err := r.entityCache.Get(ctx, id); err == nil && opt.IsPresent() {
		return true, nil
	}
	return loader()
}

func (r *RepositoryCache[T, K]) shouldInvalidateOnSave() bool {
	switch r.meta.SaveMode {
	case SaveModes.INVALIDATE:
		return true
	case SaveModes.UPDATE:
		return false
	default:
		return r.txProvider.ShouldBypassRead(r.meta.TxAware)
	}
}

// Save invokes saveFn and then synchronizes the entity cache (updating or invalidating according
// to SaveMode) and clears linked query caches (immediately or after transaction commit when TxAware is enabled).
func (r *RepositoryCache[T, K]) Save(object *T, saveFn func(*T) (*T, Error)) (*T, Error) {
	saved, err := saveFn(object)
	if err != nil {
		return nil, err
	}
	invalidateOnly := r.shouldInvalidateOnSave()
	var (
		capturedID K
		hasID      bool
		snapshot   *T
	)
	if saved != nil && r.idExtractor != nil {
		if id, ok := r.idExtractor(saved); ok {
			capturedID = id
			hasID = true
			if !invalidateOnly {
				snapshot = cache.DeepCopy(saved)
			}
		}
	}
	ctx := r.currentContext()
	if cacheErr := r.txProvider.DeferOrRun(ctx, r.meta.TxAware, func(c context.Context) Error {
		if invalidateOnly {
			return r.afterDeleteSnapshot(c, capturedID, hasID)
		}
		return r.afterSaveSnapshot(c, capturedID, hasID, snapshot)
	}); cacheErr != nil {
		r.logCacheError(ctx, "Save cache synchronization failed", cacheErr)
	}
	return saved, nil
}

// SaveAll invokes saveFn and then synchronizes the entity cache for all saved objects
// (updating or invalidating according to SaveMode) and clears linked query caches.
func (r *RepositoryCache[T, K]) SaveAll(objects []*T, saveFn func([]*T) ([]*T, Error)) ([]*T, Error) {
	saved, err := saveFn(objects)
	if err != nil {
		return nil, err
	}
	invalidateOnly := r.shouldInvalidateOnSave()
	var (
		entries            map[K]*T
		ids                []K
		hasUnextractableID bool
	)
	if len(saved) > 0 {
		if invalidateOnly {
			ids = make([]K, 0, len(saved))
			for _, obj := range saved {
				if obj == nil {
					continue
				}
				if r.idExtractor == nil {
					hasUnextractableID = true
					break
				}
				id, ok := r.idExtractor(obj)
				if !ok {
					hasUnextractableID = true
					break
				}
				ids = append(ids, id)
			}
		} else if r.idExtractor != nil {
			entries = make(map[K]*T, len(saved))
			for _, obj := range saved {
				if obj == nil {
					continue
				}
				if id, ok := r.idExtractor(obj); ok {
					entries[id] = cache.DeepCopy(obj)
				}
			}
		}
	}
	ctx := r.currentContext()
	if cacheErr := r.txProvider.DeferOrRun(ctx, r.meta.TxAware, func(c context.Context) Error {
		if invalidateOnly {
			if hasUnextractableID {
				return r.InvalidateAll(c)
			}
			return r.afterDeleteManySnapshot(c, ids)
		}
		return r.afterSaveAllSnapshot(c, entries)
	}); cacheErr != nil {
		r.logCacheError(ctx, "SaveAll cache synchronization failed", cacheErr)
	}
	return saved, nil
}

// Delete invokes deleteFn and then removes the entity from the entity cache and clears linked query caches.
func (r *RepositoryCache[T, K]) Delete(object *T, deleteFn func(*T) Error) Error {
	if err := deleteFn(object); err != nil {
		return err
	}
	var (
		capturedID K
		hasID      bool
	)
	if object != nil && r.idExtractor != nil {
		if id, ok := r.idExtractor(object); ok {
			capturedID = id
			hasID = true
		}
	}
	ctx := r.currentContext()
	if cacheErr := r.txProvider.DeferOrRun(ctx, r.meta.TxAware, func(c context.Context) Error {
		return r.afterDeleteSnapshot(c, capturedID, hasID)
	}); cacheErr != nil {
		r.logCacheError(ctx, "Delete cache invalidation failed", cacheErr)
	}
	return nil
}

// DeleteById invokes deleteFn and then evicts id from the entity cache and clears linked query caches.
func (r *RepositoryCache[T, K]) DeleteById(id K, deleteFn func(K) Error) Error {
	if err := deleteFn(id); err != nil {
		return err
	}
	ctx := r.currentContext()
	if cacheErr := r.txProvider.DeferOrRun(ctx, r.meta.TxAware, func(c context.Context) Error {
		var firstErr Error
		if err := r.entityCache.Delete(c, id); err != nil {
			firstErr = err
		}
		if err := r.InvalidateQueries(c); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}); cacheErr != nil {
		r.logCacheError(ctx, "DeleteById cache invalidation failed", cacheErr)
	}
	return nil
}

// InvalidateQueries clears all query caches registered for this repository.
func (r *RepositoryCache[T, K]) InvalidateQueries(ctx context.Context) Error {
	r.queryCacheMu.RLock()
	caches := make([]Cache[string, any], 0, len(r.queryCaches))
	for _, qc := range r.queryCaches {
		caches = append(caches, qc)
	}
	r.queryCacheMu.RUnlock()

	var firstErr Error
	for _, qc := range caches {
		if err := qc.Clear(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// InvalidateAll clears both the entity cache and all linked query caches.
func (r *RepositoryCache[T, K]) InvalidateAll(ctx context.Context) Error {
	var firstErr Error
	if err := r.entityCache.Clear(ctx); err != nil {
		firstErr = err
	}
	if err := r.InvalidateQueries(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

//nolint:revive // flag-parameter: hasID distinguishes extracted IDs from zero-value keys
func (r *RepositoryCache[T, K]) afterSaveSnapshot(ctx context.Context, id K, hasID bool, snapshot *T) Error {
	var firstErr Error
	if hasID {
		if err := r.entityCache.Set(ctx, id, snapshot); err != nil {
			firstErr = err
		}
	}
	if err := r.InvalidateQueries(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (r *RepositoryCache[T, K]) afterSaveAllSnapshot(ctx context.Context, entries map[K]*T) Error {
	var firstErr Error
	if len(entries) > 0 {
		if err := r.entityCache.SetMany(ctx, entries); err != nil {
			firstErr = err
		}
	}
	if err := r.InvalidateQueries(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

func (r *RepositoryCache[T, K]) afterDeleteManySnapshot(ctx context.Context, ids []K) Error {
	var firstErr Error
	if len(ids) > 0 {
		if err := r.entityCache.DeleteMany(ctx, ids); err != nil {
			firstErr = err
		}
	}
	if err := r.InvalidateQueries(ctx); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

//nolint:revive // flag-parameter: hasID distinguishes extracted IDs from zero-value keys
func (r *RepositoryCache[T, K]) afterDeleteSnapshot(ctx context.Context, id K, hasID bool) Error {
	if hasID {
		var firstErr Error
		if err := r.entityCache.Delete(ctx, id); err != nil {
			firstErr = err
		}
		if err := r.InvalidateQueries(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
		return firstErr
	}
	return r.InvalidateAll(ctx)
}

func (r *RepositoryCache[T, K]) queryCacheFor(fieldMeta *FieldCacheMetadata) (Cache[string, any], Error) {
	explicitTarget := false
	targetName := r.meta.QueryRegion
	if fieldMeta.Name != "" {
		targetName = fieldMeta.Name
		explicitTarget = true
	} else if fieldMeta.Region != "" {
		targetName = fieldMeta.Region
		explicitTarget = true
	}
	l1Only := r.meta.L1Only || fieldMeta.L1Only
	if l1Only && !r.meta.L1Only && !explicitTarget {
		// Isolate per-field L1-only queries into a dedicated L1-only region so reads never hit L2.
		targetName = r.meta.QueryRegion + ".l1"
	}

	r.queryCacheMu.Lock()
	defer r.queryCacheMu.Unlock()

	base := r.manager.ConfigFor(targetName)
	cfg := buildQueryConfig(&base, &r.meta, fieldMeta)
	opts := []CacheOption[string, any]{WithConfig[string, any](cfg)}
	if l1Only {
		opts = append(opts, WithDisableL2[string, any]())
	}

	// Delegate lookup and L1-only compatibility checks to cache.GetCache so an existing
	// L2-backed region can never be silently reused by an L1-only field.
	qc, err := cache.GetCache[string, any](r.manager, targetName, opts...)
	if err != nil {
		return nil, err
	}
	r.queryCaches[targetName] = qc
	return qc, nil
}

func (r *RepositoryCache[T, K]) evictQueryKey(
	ctx context.Context,
	fieldMeta *FieldCacheMetadata,
	primary Cache[string, any],
	cacheKey string,
) Error {
	firstErr := primary.Delete(ctx, cacheKey)
	if fieldMeta.Name == "" && fieldMeta.Region == "" && !r.meta.L1Only {
		r.queryCacheMu.RLock()
		l1QC, ok := r.queryCaches[r.meta.QueryRegion+".l1"]
		r.queryCacheMu.RUnlock()
		if ok && l1QC != primary {
			if err := l1QC.Delete(ctx, cacheKey); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

func (r *RepositoryCache[T, K]) currentContext() context.Context {
	if r.txManager != nil {
		if ctx := r.txManager.GetContext(); ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

func (r *RepositoryCache[T, K]) logCacheError(ctx context.Context, msg string, err Error) {
	if logger := r.manager.Logger(); logger != nil {
		logger.WarnContext(ctx, msg, "repo", r.meta.Name, "error", err.Error())
	}
}

func defaultRepoCacheName[T any]() string {
	rt := reflect.TypeFor[T]()
	for rt.Kind() == reflect.Pointer {
		rt = rt.Elem()
	}
	if rt.Name() == "" {
		return "entity"
	}
	return strings.ToLower(rt.Name())
}

func buildEntityConfig(base *CacheConfig, meta *RepoMetadata) CacheConfig {
	cfg := *base
	if meta.HasTTL {
		cfg.TTL = meta.TTL
	}
	if meta.HasTTI {
		cfg.TTI = meta.TTI
	}
	if meta.L2Provider != "" {
		cfg.L2.Provider = meta.L2Provider
	}
	if meta.CacheNil {
		cfg.NegativeCache.Enabled = true
	}
	if meta.HasClone {
		cfg.CloneMode = meta.CloneMode
	} else if cfg.CloneMode == CloneModes.NONE {
		cfg.CloneMode = CloneModes.AUTO
	}
	return cfg
}

func buildQueryConfig(base *CacheConfig, meta *RepoMetadata, fieldMeta *FieldCacheMetadata) CacheConfig {
	cfg := buildEntityConfig(base, meta)
	if fieldMeta.HasTTL {
		cfg.TTL = fieldMeta.TTL
	}
	if fieldMeta.HasTTI {
		cfg.TTI = fieldMeta.TTI
	}
	if fieldMeta.HasCacheNil {
		cfg.NegativeCache.Enabled = fieldMeta.CacheNil
	}
	return cfg
}
