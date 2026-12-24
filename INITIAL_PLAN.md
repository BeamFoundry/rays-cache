# Initial Plan — `github.com/BeamFoundry/rays-cache`

A tiered (L1 local + optional L2 distributed), type-safe, Rays-native caching system designed both as a general-purpose Go cache and as the caching foundation for `rays-orm` and `rays-data-mongo` repositories, with a clean invalidation seam for future cross-instance Rays messaging.

---

## Architecture Overview

```mermaid
flowchart TB
    subgraph App["Application / Persistence Modules"]
        Svc["Services (GetCache[K,V] / CacheRef[K,V])"]
        Repo["rays-orm / rays-data-mongo Repositories"]
    end

    subgraph Core["github.com/BeamFoundry/rays-cache (Root Module)"]
        PkgRepo["pkg/repo (Cacheable marker, @:Cache tags, RepositoryCache[T,K], Tx enlistment)"]
        PkgCore["pkg/core (Cache[K,V], CacheManager, EvictionPolicy, L2Store, Codec, InvalidationBus, CacheEventListener)"]
        PkgCache["pkg/cache (Tiered L1+L2, Sharded L1, Singleflight, TTL/TTI/Jitter, WriteThrough/Around/Behind, CloneMode)"]
        PkgEvict["pkg/eviction (7 Policies in PR #1: SIEVE, FIFO, LIFO, Random, LRU, MRU, TLRU)"]
        PkgCodec["pkg/codec (JSON, Gob, Msgpack, CBOR + Gzip)"]
        AutoCfg["internal/autoconfig (rays.cache YAML defaults, ConfigurationProperties, Lifecycle/Shutdown)"]
    end

    subgraph SubMods["Optional Go Sub-Modules"]
        Redis["pkg/l2/drivers/redis"]
        Valkey["pkg/l2/drivers/valkey"]
        Memcache["pkg/l2/drivers/memcache"]
        Otel["pkg/contrib/otel"]
    end

    subgraph Future["Future Part 2"]
        Msg["Rays Messaging Adapter -> InvalidationBus"]
    end

    Svc --> PkgCore
    Repo --> PkgRepo
    PkgRepo --> PkgCore
    PkgCore --> PkgCache
    PkgCache --> PkgEvict
    PkgCache --> PkgCodec
    PkgCache -. "Optional L2Store" .-> Redis
    PkgCache -. "Optional L2Store" .-> Valkey
    PkgCache -. "Optional L2Store" .-> Memcache
    PkgCache -. "CacheEventListener" .-> Otel
    PkgCache -. "Optional InvalidationBus" .-> Msg
    AutoCfg --> PkgCore
```

---

## Module & Package Layout

### File Count Budget (PR #1 — Strictly < 100 Total Files for CodeRabbit)

- **Existing repository files**: 23 (+ `INITIAL_PLAN.md` = 24)
- **New files in PR #1**: ~53 (consolidating Ginkgo suite bootstraps into package `_test.go` files and grouping closely related policies/codecs)
- **Projected total**: **~77 files** (comfortable headroom under the 100-file CodeRabbit limit).
- **Deferred to post-PR #1**:
  - Remaining 10 eviction policies (`Clock`, `Clock-Pro`, `LFU`, `LFUDA`, `SLRU`, `2Q`, `ARC`, `CAR`, `W-TinyLFU`, `S3-FIFO`) — pluggable `EvictionPolicy` interface & registry are built in PR #1 so they drop straight in.
  - Full Hugo documentation (`docs/content/docs/*`), `README.md`, and `AGENTS.md`.
  - Cross-instance L1 invalidation messaging adapter (Part 2, once the Rays messaging project is ready).

### Root Module (`github.com/BeamFoundry/rays-cache`)

| Package | Responsibility |
| :--- | :--- |
| `rays_cache.go` (`package rays_cache`) | Blank-import entrypoint registering `internal/autoconfig`, built-in eviction policies, and codecs |
| `pkg/core` | Public contracts, enums (`lang.Enum`), config structs, `Cache[K, V]`, `CacheManager`, `UntypedCache`, `CacheStats`, `EvictionPolicy[K]`, `L2Store`, `L2StoreEngine`, `Codec`, `Weigher[K, V]`, `Copier[V]`, `KeyEncoder[K]`, `Clock`, `CacheEventListener`, `InvalidationBus` & `InvalidationEvent`, `Cacheable` marker |
| `pkg/eviction` | 7 built-in eviction policies (`SIEVE`, `FIFO`, `LIFO`, `Random`, `LRU`, `MRU`, `TLRU`) + factory registry (default: `SIEVE`) |
| `pkg/codec` | `JSON` (default), `Gob`, `Msgpack`, `CBOR` codecs + `Gzip` compression wrapper + codec registry |
| `pkg/cache` | Tiered L1 + L2 `Cache[K, V]` implementation, sharded L1 store, panic-safe singleflight `GetOrLoad`, TTL/TTI/jitter, janitor sweep, negative caching, `WriteThrough`/`WriteAround`/`WriteBehind`, generation-based L2 `Clear()` with short refresh TTL, `CloneMode`, `DefaultCacheManager`, `GetCache[K, V]`, `CacheRef[K, V]` |
| `pkg/repo` | Repository caching facade & metadata engine (zero dependency on `rays-orm` or `rays-data-mongo`): `Cacheable` marker & `@:"Cache{...}"` tag parser, `RepositoryCache[T, K]`, entity-by-ID helpers, derived query `func` wrapper/decorator, deterministic length-prefixed argument key builder, dynamic query-func & `Stream[T]` bypass, `TransactionProvider` enlistment |
| `pkg/testing` | Deterministic `FakeClock`, controllable in-memory `FakeL2Store` (error injection, latency, call inspection), `RecordingInvalidationBus`, `RecordingEventListener` |
| `internal/autoconfig` | Embedded `config/cache.yaml`, `ConfigurationProperties` (`rays.cache`), default `CacheManager` & `Codec` Beams, graceful `PreDestroy`/`Shutdown` |

### Sub-Modules (Isolated `go.mod` files, matching `rays-fiber` / `rays-orm` / `rays-echo`)

| Sub-Module | Driver / Dependency | Purpose |
| :--- | :--- | :--- |
| `pkg/l2/drivers/redis` | `github.com/redis/go-redis/v9` | Redis L2 driver (`rays.cache.l2.redis.<instance>`, single/cluster/sentinel/TLS/override hooks, pipelined GET+PTTL) |
| `pkg/l2/drivers/valkey` | `github.com/valkey-io/valkey-go` | Valkey L2 driver (`rays.cache.l2.valkey.<instance>`, standalone/cluster/TLS/override hooks, pipelined GET+PTTL) |
| `pkg/l2/drivers/memcache` | `github.com/bradfitz/gomemcache/memcache` | Memcached L2 driver (`rays.cache.l2.memcache.<instance>`, multi-server, timeout, max idle conns) |
| `pkg/contrib/otel` | `go.opentelemetry.io/otel` (`metric` + `trace`) | `CacheEventListener` & `CacheManager` OTel instrumentation (counters, histograms, spans) |

---

## Detailed Design Decisions

### 1. Core Generic `Cache[K comparable, V any]` & DI Ergonomics
- **Context-first API** returning Rays `Optional[V]` and `Error`:
  - `Get(ctx, key) (Optional[V], Error)`
  - `Set(ctx, key, value, opts...) Error`
  - `GetOrLoad(ctx, key, loader func(context.Context) (Optional[V], Error), opts...) (Optional[V], Error)` — coalesces concurrent misses per key via panic-safe `singleflight` (recovers loader panics without wedging the in-flight map; individual waiter cancellation returns `ctx.Err()` without aborting shared load while other waiters remain).
  - `Delete(ctx, key) Error`, `Clear(ctx) Error`
  - `GetMany(ctx, keys) (map[K]V, Error)`, `SetMany(ctx, entries, opts...) Error`, `DeleteMany(ctx, keys) Error`
  - `Stats() CacheStatsSnapshot`, `Name() string`, `Close() Error`
- **Negative caching**: When enabled (`negativeCache.enabled: true`), `GetOrLoad` caches `OptionalEmpty[V]()` tombstones for `negativeCache.ttl` only when `err == nil` (loader errors are never negatively cached).
- **Deterministic `KeyEncoder[K]`**: Type-aware canonical encoding for primitives, `encoding.TextMarshaler`, `fmt.Stringer`, and length-prefixed composite/query argument encoding so distinct values (e.g., `("a:b", "c")` vs `("a", "b:c")`) can never collide.
- **DI ergonomics**:
  1. `GetCache[K, V](manager CacheManager, name string, opts ...CacheOption[K, V]) (Cache[K, V], Error)` — usable in `PostConstruct` or `Configuration` factory methods to expose typed `Cache[K, V]` Beams for `@:"Inject"`.
  2. Embeddable/injectable `CacheRef[K, V]` helper (implementing `InnerBeamPostConstruct`) for Services declaring ``users CacheRef[uint, *User] `@:"Cache{name=users}"` `` (also supporting shorthand `@:"Cache{users}"`).
- **Value isolation (`CloneMode`)**: `NONE` (default for generic caches), `AUTO` (uses `Copier[V]` if implemented, else reflection deep-copy), `DEEP_COPY` (reflection deep-copy), `CODEC` (round-trip via configured codec). Enabled (`AUTO`) by default for `pkg/repo` entity caches.

### 2. L1 Cache & 7 Eviction Policies in PR #1 (`pkg/eviction`)
- All policies implement a clean `EvictionPolicy[K comparable]` interface (`OnAdd(key, cost, expiry)`, `OnAccess(key)`, `OnUpdate(key, cost, expiry)`, `OnRemove(key)`, `Evict() (K, bool)`, `Len() int`, `Clear()`) so users (and PR #2) can register additional policies via Rays DI or the policy registry.
- **Built-in policies in PR #1 (7 total, default `SIEVE`)**:
  - `SIEVE` (default — lazy promotion + quick demotion hand)
  - `FIFO` (First-In, First-Out)
  - `LIFO` (Last-In, First-Out)
  - `Random` (uniform random eviction)
  - `LRU` (Least Recently Used)
  - `MRU` (Most Recently Used)
  - `TLRU` (Time-aware LRU — prioritizes expired entries and factors remaining TTL into eviction order)
- **Follow-up PR #2 policies**: `Clock`, `Clock-Pro`, `LFU`, `LFUDA`, `SLRU`, `2Q`, `ARC`, `CAR`, `W-TinyLFU`, `S3-FIFO`.
- **Capacity & Expiration**:
  - Bounded by `maxEntries` and/or `maxCost` (via pluggable `Weigher[K, V]`).
  - Independent `TTL` (time-to-live), `TTI` (sliding time-to-idle), per-entry overrides, and optional `ttlJitter` percentage.
  - Lazy expiration on read + periodic background janitor goroutine (gracefully stopped on Rays `PreDestroy`/`Shutdown`).
  - Optional power-of-two sharding (`shards`, default `1` or configurable) for high-concurrency L1 workloads.

### 3. L2 Distributed Cache & Codecs
- **Read path**: `L1` -> `L2` (on hit, decode & backfill L1 using `min(l1.ttl, remainingL2TTL)` when remaining TTL is returned by the L2 driver via pipelined `GET`+`PTTL`, falling back to `l1.ttl` on drivers like Memcached that do not expose remaining TTL) -> `Loader` (coalesced by singleflight, populates L1 + L2).
- **Write modes**:
  - `WRITE_THROUGH` (default): synchronous write to L1 and L2.
  - `WRITE_AROUND`: writes directly to L2 and invalidates L1 (or populates L1 on read).
  - `WRITE_BEHIND`: immediate L1 update + bounded async channel/batch worker flushing `Set` operations to L2 (with configurable batch size/flush interval and deterministic flush on `PreDestroy`/`Shutdown`). `Delete` and `Clear` cancel any pending buffered `Set` for the affected key(s) and execute synchronously against L2 to prevent delete-resurrection races.
- **Namespace & O(1) `Clear()` with Generation Refresh TTL**:
  - L2 keys formatted as `<prefix>:<cacheName>:g<gen>:<encodedKey>`.
  - `Clear()` atomically increments `<prefix>:<cacheName>:__gen` on L2.
  - The locally cached generation number refreshes after a short configurable `genRefreshTTL` (e.g., `2s`; `0` always verifies on L2) and is immediately invalidated by `ApplyRemoteInvalidation(CLEAR)` so `Clear()` stays consistent across instances.
- **Failure handling**: `FAIL_OPEN` (default: log warning, emit `OnL2Error`, increment `L2Errors`, fall back cleanly to L1/loader) or `FAIL_CLOSED` (propagate `Error`).
- **Codecs (`pkg/codec`)**: `JSON` (default, stdlib), `Gob` (stdlib), `Msgpack` (`github.com/vmihailenco/msgpack/v5`), `CBOR` (`github.com/fxamacker/cbor/v2`), plus optional `Gzip` wrapper (`compression: gzip`).
- **L2 Drivers (`pkg/l2/drivers/*`)**: Each driver sub-module follows `rays-fiber`'s pattern: `ConfigurationProperties` under `rays.cache.l2.<driver>.<instance>`, optional TLS & config override hooks, `L2StoreEngine` registered by qualifier (`redis`, `valkey`, `memcache`), clean `Close()` on `Shutdown`.

### 4. Repository Caching (`pkg/repo`) & Transaction Awareness
- **Opt-in & Struct Tags (Rays `@:"..."` grammar)**:
  - Uses Rays' exact `@:"Directive{k=v,k=v,...}"` tag syntax (matching `@:"Inject{GroupBy=Server,Default=primary}"` in `rays/internal/container/tags.go`, which only triggers DI when `Inject`/`Autowired` is present, so `@:"Cache{...}"` coexists cleanly with Rays DI).
  - Repository structs embed `Cacheable` with struct tags, and derived query `func` fields use `@:"Cache{...}"`, `@:"CacheSkip"`, or `@:"CacheEvict{...}"`:
    ```go
    type UserRepository struct {
        OrmRepository[User, uint]
        Cacheable `Name:"users" TTL:"5m" L2:"redis:primary" TxAware:"true"`

        findByName   func(string) *User                            `@:"Cache{ttl=2m,cacheNil=true}"`
        listByStatus func(string, ...OrmQueryFunc) ([]User, Error) `@:"Cache{name=users.byStatus,ttl=1m}"`
        findFresh    func(string) *User                            `@:"CacheSkip"`
        purgeCache   func(string) Error                            `@:"CacheEvict{all=true}"`
    }
    ```
  - `pkg/repo.ParseRepoMetadata(parentType)` extracts repo-level `Cacheable` config and per-field `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` directives (`name`, `region`, `ttl`, `tti`, `key`, `cacheNil`, `evict`, `evictAll`, `skip`, `l1Only`, `bypassTx`), validating tags fail-fast at startup.
  - `RepositoryCache[T, K]` exposes entity helpers (`FindById`, `ExistsById`, `Save`, `SaveAll`, `Delete`, `DeleteById`) and `WrapQueryFunc(field reflect.StructField, fn func([]reflect.Value) []reflect.Value)` so `rays-orm` and `rays-data-mongo` can wrap both CRUD and auto-generated query methods cleanly inside their own `PostConstruct`.
  - **Dynamic query-func & Stream safety**: Automatically bypasses cache when non-empty dynamic query-func args (e.g., `...OrmQueryFunc` / `...MongoQueryFunc`) or `Stream[T]` return types are encountered.
  - **Write invalidation**: `Save`/`SaveAll`/`Delete`/`DeleteById` update/evict entity key `K` and invalidate the linked query cache region.
- **Transaction Awareness (`TransactionProvider`)**:
  - When `txManager.IsActive()` is `true` (and `TxAware` is enabled, the default):
    - **Reads** bypass the shared cache and hit the DB directly (preserving SQL/Mongo transaction isolation and read-your-own-writes).
    - **Writes** enlist a goroutine-local `cacheTxProvider` (`TransactionProvider`) into `txManager` and buffer pending cache mutations (evictions/puts/region clears).
    - On `Commit()`: applies buffered invalidations/updates to L1/L2 (and emits invalidation events).
    - On `Rollback()` / `End()` without commit: discards buffered operations without touching L1 or L2.

### 5. Extension Seams (Events & Part 2 Cross-Instance Invalidation)
- **`CacheEventListener`** (multiple listeners supported via slice `@:"Inject"`):
  - `OnHit(ctx, event)`, `OnMiss(ctx, event)`, `OnSet(ctx, event)`, `OnEvict(ctx, event)`, `OnDelete(ctx, event)`, `OnClear(ctx, event)`, `OnL2Error(ctx, event)`.
- **`InvalidationBus`** (injected via `Optional[InvalidationBus]` into `DefaultCacheManager`):
  - `Publish(ctx context.Context, event InvalidationEvent) Error`
  - `Subscribe(handler func(context.Context, InvalidationEvent) Error) Error`
  - `InvalidationEvent`: `{InstanceID, CacheName, Action (DELETE | CLEAR), Reason (WRITE | DELETE | CLEAR | EVICTION | EXPIRED), Keys []string, Timestamp}`.
  - Per-cache propagation config (`invalidation.propagateWrites`, `propagateDeletes`, `propagateClears`, `propagateEvictions`, `propagateExpirations`).
  - `CacheManager.ApplyRemoteInvalidation(ctx, event)`: drops events whose `InstanceID == localInstanceID` (self-echo suppression), evicts **L1 only** (and invalidates cached L2 generation on `CLEAR`) without touching L2 or re-publishing to the bus.

### 6. Configuration (`rays.cache` YAML)
Embedded default config in `internal/autoconfig/config/cache.yaml`:
```yaml
rays:
  cache:
    enabled: true
    instanceId: ""          # auto-generated UUID if empty
    keyPrefix: "rays:cache"
    defaults:
      policy: SIEVE
      maxEntries: 10000
      maxCost: 0
      shards: 1
      ttl: 5m
      tti: 0s
      ttlJitter: 0.0
      janitorInterval: 1m
      cloneMode: NONE
      codec: JSON
      compression: NONE
      writeMode: WRITE_THROUGH
      failMode: FAIL_OPEN
      negativeCache:
        enabled: false
        ttl: 30s
      l2:
        provider: ""        # e.g. "redis:primary", "valkey:primary", "memcache:primary"
        ttl: 15m
        genRefreshTtl: 2s
      writeBehind:
        bufferSize: 1024
        batchSize: 64
        flushInterval: 100ms
      invalidation:
        propagateWrites: true
        propagateDeletes: true
        propagateClears: true
        propagateEvictions: false
        propagateExpirations: false
    caches: {}              # per-named-cache overrides (alphanumeric/underscore keys)
```

---

## Verification & Quality Plan

1. **Tooling & Sub-Module CI**: Update `Makefile`, `.github/workflows/codecov.yml`, and `.github/workflows/release-please-*.json` to build, vet, format, lint, and enforce exact **100% statement coverage** across root + all 4 sub-modules (`pkg/l2/drivers/redis`, `pkg/l2/drivers/valkey`, `pkg/l2/drivers/memcache`, `pkg/contrib/otel`).
2. **Unit Tests (Offline, 100% Statement Coverage)**:
   - Every PR #1 eviction policy (`SIEVE`, `FIFO`, `LIFO`, `Random`, `LRU`, `MRU`, `TLRU`) verified for exact algorithmic behavior, capacity/cost eviction, updates, removals, clear, and edge cases.
   - Tiered L1+L2 tests using `FakeClock`, `FakeL2Store`, `RecordingInvalidationBus`, and `RecordingEventListener`.
   - `pkg/repo` tests covering `@:"Cache{...}"` tag parsing, validation failures, entity CRUD caching, derived query wrapping, dynamic query-func & `Stream[T]` bypass, write-triggered region invalidation, and `TransactionManager` commit/rollback deferred invalidation.
   - Driver unit tests (mock/fake clients) + OTel metrics/spans unit tests using OTel SDK `ManualReader` and `tracetest.NewInMemoryExporter()`.
3. **Integration Tests (`//go:build integration`)**: Testcontainers-backed tests for Redis, Valkey, and Memcached drivers.
4. **Deferred to Follow-up PRs**:
   - Remaining 10 eviction policies, full Hugo `docs/` / `README.md` / `AGENTS.md`, and Part 2 messaging adapter.
   - **TODO (`rays` core)**: Implement `TransactionManager.AfterCommit` in `github.com/BeamFoundry/rays`, then update `CacheTransactionProvider` (`pkg/repo/tx.go`) to publish deferred cache mutations strictly after all backing providers commit.
