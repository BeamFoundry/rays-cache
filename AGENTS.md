# AGENTS.md — BeamFoundry Rays Cache Guide

This guide summarizes the architecture, conventions, APIs, configuration, and quality gates of **BeamFoundry Rays Cache** (`github.com/BeamFoundry/rays-cache`, Go 1.27+, built on `github.com/BeamFoundry/rays`).

---

## 1. General Conventions

- **Dot Imports**: Application and internal code conventionally dot-import Rays and Rays Cache core packages:
  ```go
  import (
      . "github.com/BeamFoundry/rays/pkg/core"
      . "github.com/BeamFoundry/rays/pkg/lang"
      . "github.com/BeamFoundry/rays-cache/pkg/core"
  )
  ```
- **Stereotype Retention**: Keep Rays Beams reachable from dead-code elimination using:
  ```go
  var _, _ = any(&MyBean{}).(Stereotype)
  ```
- **Encapsulation**: Keep injected fields (`@:"Inject"`) and `ConfigurationProperties` fields unexported.
- **Error Handling**: Return structured Rays `Error` using `NewCacheError` / `NewCacheWrappedError` and the canonical error names (`CacheErrorName`, `CacheConfigErrorName`, `CacheCodecErrorName`, `CacheL2ErrorName`, `CacheClosedErrorName`, `CacheTagErrorName`). Note: never embed `lang.Error` directly in a struct (it shadows `Error() string`); use a type alias (`type baseError = Error`) if wrapping.

---

## 2. Repository & Multi-Module Layout

| Module / Package | Responsibility |
| :--- | :--- |
| `github.com/BeamFoundry/rays-cache` (root) | Blank-import entrypoint (`rays_cache.go`) registering `internal/autoconfig` |
| `internal/autoconfig` | Embedded default `config/cache.yaml`, `rays.cache` `ConfigurationProperties`, `CacheManager` provider, and `PreDestroy` lifecycle hook |
| `pkg/core` | Generic `Cache[K, V]`, `UntypedCache`, `CacheManager`, `EvictionPolicy[K]`, `L2Store`, `L2StoreEngine`, `Codec`, `Weigher`, `Copier`, `KeyEncoder`, `DefaultKeyEncoder`, `EncodeArgsKey`, `CacheEventListener`, `InvalidationBus`, `CacheConfig`, enums, options |
| `pkg/eviction` | 17 built-in L1 eviction policies + `RegisterCustomPolicy` / `UnregisterCustomPolicy` / `New[K]` |
| `pkg/codec` | `JSON`, `GOB`, `MSGPACK`, `CBOR` codecs + optional `GZIP` wrapper + `Resolve(codecType, compression)` |
| `pkg/cache` | `TieredCache[K, V]`, sharded L1 (`shardedL1`), singleflight, write-behind worker queue, value cloning (`NONE`/`AUTO`/`DEEP_COPY`/`CODEC` + `DeepCopy`), `DefaultCacheManager`, `GetCache[K, V]`, `CacheRef[K, V]`, `CacheRefs`, `BindCacheRefs` |
| `pkg/repo` | `Cacheable` metadata parser (`ParseRepoMetadata`, `ParseFieldCacheTag`), `RepositoryCache[T, K]`, `WrapQueryFunc`, `CacheTransactionProvider` |
| `pkg/testing` | Deterministic test doubles: `FakeClock`, `FakeL2Store`, `RecordingInvalidationBus`, `RecordingEventListener` |
| `pkg/l2/drivers/redis` *(sub-module)* | `go-redis/v9` `L2Store` + `L2StoreEngine` (`Qualifier:"redis"`), `RedisConfigOverride`, `RedisTLSConfigProvider` |
| `pkg/l2/drivers/valkey` *(sub-module)* | `valkey-go` `L2Store` + `L2StoreEngine` (`Qualifier:"valkey"`), `ValkeyConfigOverride`, `ValkeyTLSConfigProvider` |
| `pkg/l2/drivers/memcache` *(sub-module)* | `gomemcache` `L2Store` + `L2StoreEngine` (`Qualifier:"memcache"`), `MemcacheConfigOverride` |
| `pkg/l2/drivers/olric` *(sub-module)* | `olric-data/olric` `L2Store` + `L2StoreEngine` (`Qualifier:"olric"`), client & embedded modes, `NativePubSubProvider`, `OlricConfigOverride`, `OlricEmbeddedConfigOverride`, `OlricTLSConfigProvider` |
| `pkg/contrib/otel` *(sub-module)* | `OtelCacheEventListener` recording OpenTelemetry counters (`rays.cache.*`) and span events |

> **Sub-module dependency rule**: All 5 sub-modules independently declare `github.com/BeamFoundry/rays-cache <version> // x-release-please-version` alongside a local parent `replace` (`=> ../../..` for `pkg/contrib/otel`, `=> ../../../..` for `pkg/l2/drivers/*`, matching `rays-fiber`) so local builds, `GOWORK=off` checks, and CI always evaluate submodules against the local parent checkout without needing a `go.work` file (Go ignores `replace` when external consumers require the sub-module).

---

## 3. Configuration (`rays.cache`)

Default embedded YAML lives in `internal/autoconfig/config/cache.yaml`:

```yaml
rays:
  cache:
    enabled: true
    instanceId: ""            # auto-generated UUID if empty
    keyPrefix: "rays:cache"
    defaults:
      policy: SIEVE           # 17 built-in policies; hyphens normalized (e.g. S3-FIFO -> S3_FIFO, 2Q -> TWO_Q)
      customPolicy: ""        # overrides policy when non-empty
      maxEntries: 10000       # 0 = unlimited entries
      maxCost: 0              # 0 = unlimited cost (used with Weigher / WithCost)
      shards: 1               # must be >= 1
      ttl: 5m                 # 0 = no TTL expiration
      tti: 0s                 # 0 = no sliding expiration (capped by absolute TTL when both > 0)
      ttlJitter: 0.0          # [0.0, 1.0], rejects NaN
      janitorInterval: 1m     # 0 = disable background janitor sweep
      cloneMode: NONE         # NONE | AUTO | DEEP_COPY | CODEC
      codec: JSON             # JSON | GOB | MSGPACK | CBOR
      compression: NONE       # NONE | GZIP
      writeMode: WRITE_THROUGH # WRITE_THROUGH | WRITE_AROUND | WRITE_BEHIND
      failMode: FAIL_OPEN     # FAIL_OPEN | FAIL_CLOSED
      negativeCache:
        enabled: false
        ttl: 30s
      l2:
        provider: ""          # "<driver>" or "<driver>:<instance>", e.g. "redis:primary"
        ttl: 15m
        genRefreshTtl: 2s     # how often local generation counter is refreshed from L2
      writeBehind:
        bufferSize: 1024
        batchSize: 64
        flushInterval: 100ms
      invalidation:
        mode: AUTO            # AUTO | NATIVE | MESSAGING | NONE
        broker: "default"     # Rays MessagingProvider broker name
        topic: ""             # default: "<keyPrefix>:invalidation"
        propagateWrites: true
        propagateDeletes: true
        propagateClears: true
        propagateEvictions: false
        propagateExpirations: false
    caches: {}                # per-cache overrides (pointer-backed: explicit 0/false/"" overrides defaults)
```

- Invalid enum names or invalid config values (such as `shards: 0`) return configuration errors during container initialization; they never silently fall back to defaults.
- Named cache overrides distinguish absent keys (inherit from `defaults`) from explicitly supplied `0`, `false`, or `""` values.

---

## 4. Core APIs & Semantics

### `CacheManager`, `GetCache`, and `CacheRef`
- Blank-importing `_ "github.com/BeamFoundry/rays-cache"` registers `CacheManager` (backed by `*cache.DefaultCacheManager`) and a `PreDestroy` shutdown hook (`CacheLifecycleHook`).
- `cache.GetCache[K, V](mgr, name, opts...)` resolves YAML config, codec, L2 store, listeners, clock, and invalidation bus, creates the cache if absent, or returns the existing cache after checking type compatibility **and** L1-only compatibility (`WithDisableL2` cannot silently reuse an L2-enabled cache).
- Embed `cache.CacheRefs` on any Rays Beam to auto-bind `cache.CacheRef[K, V]` fields tagged with `@:"Cache{Name=users,TTL=5m,TTI=1m,L1Only=true}"` (or `@:"Cache"` to default to the field name, bare `L1Only` flag `@:"Cache{Name=users,L1Only}"`, `${path:default}` placeholders, or direct YAML config object binding `@:"Cache${app.cache.users}{L1Only}"`). `BindCacheRefs` parses and validates every `CacheRef` field via Rays `DefaultTypeCache.BindMember` (enforcing `gte=0` on `TTL`/`TTI` and ignoring non-`CacheRef` fields) in a first pass before resolving or registering any cache, so a malformed tag leaves `parent` and `manager` untouched.

### `TieredCache[K, V]` Guarantees
- **Sharded L1**: Each shard enforces its share of `MaxEntries` and `MaxCost` without exceeding aggregate budgets (`sum(shardLimits) <= MaxEntries/MaxCost`), uses overflow-safe cost accounting, and caps TTI sliding expiry at the absolute TTL deadline.
- **Singleflight (`GetOrLoad`)**: Coalesces concurrent misses per key, double-checks L1 inside the flight, clones caller results independently *after* the flight returns, and fences commits against concurrent `Delete`/`Clear` via per-key & namespace revisions so stale loads cannot repopulate invalidated entries.
- **L2 Generation-Based `Clear()`**: `Clear` bumps an L2 generation counter (serialized via a context-cancellable gate) and updates local generation monotonically so stale fetches or concurrent clears cannot revert the namespace. Under `FAIL_OPEN`, if `BumpGeneration` fails, the remote generation state is unknown (it may or may not have advanced on L2); `Clear` records the L2 error and returns `nil` without advancing the local generation (use `FAIL_CLOSED` when remote invalidation failures must error). `Delete` refreshes generation before deleting from L2.
- **Write Modes**:
  - `WRITE_THROUGH`: writes L1 + L2 synchronously.
  - `WRITE_AROUND`: writes L2 synchronously and evicts L1 (next read backfills from L2).
  - `WRITE_BEHIND`: writes L1 immediately and batches L2 writes asynchronously via `writeBehindQueue` (with bounded deadline buckets, in-flight barriers coordinated with `Delete`/`Clear`, and post-flush peer invalidation notifications).
- **Cloning (`CloneMode`)**:
  - `NONE`: zero-copy (caller must not mutate cached references).
  - `AUTO`: skips cloning for immutable types (scalars, strings, `time.Time`, structs of immutables); deep-copies mutable references (pointers, slices, maps) with cycle preservation and named-pointer type preservation.
  - `DEEP_COPY`: always deep-copies (or calls custom `Copier[V]`).
  - `CODEC`: round-trips through the configured `Codec`.
- **Key Encoding (`pkg/core/key_encoder.go`)**:
  - `DefaultKeyEncoder[K]`: encodes concrete primitive keys compactly (so e.g. `int(1)` and `string("1")` both encode to `"1"` if separate caches share the same name/prefix in L2); includes runtime type identity for interface-typed keys, named primitives, and composite structs; normalizes `-0.0` to `+0.0` (matching Go map equality), detects typed-nils before interface dispatch, rejects pointer-bearing keys (unless custom `KeyEncoder` is supplied), detects cycles, and enforces a cumulative expansion budget.
  - `EncodeArgsKey`: preserves distinct `-0.0` vs `+0.0`, traverses pointer values safely with cycle & budget guards, and deterministically sorts map entries.

---

## 5. Built-in Eviction Policies (`pkg/eviction`)

17 policies wired in `eviction.New[K]`:
`SIEVE`, `FIFO`, `LIFO`, `RANDOM`, `LRU`, `MRU`, `TLRU`, `CLOCK`, `CLOCK_PRO`, `LFU`, `LFUDA`, `SLRU`, `TWO_Q`, `ARC`, `CAR`, `W_TINYLFU`, `S3_FIFO`.

YAML aliases accepted by `internal/autoconfig`: `CLOCK-PRO`, `2Q`, `W-TINYLFU`, `S3-FIFO` (case-insensitive, `-` normalized to `_`).

Custom policies:
- `eviction.RegisterCustomPolicy(name, func(capacity int, clock Clock) any { ... })` + `customPolicy: <name>` in YAML.
- Or programmatically via `WithEvictionPolicy[K, V](policy)`.

---

## 6. L2 Driver & OTel Sub-Modules

- **Redis (`pkg/l2/drivers/redis`)**: `rays.cache.l2.redis.<instance>` (`host`, `port`, `addrs`, `masterName`, `username`, `password`, `clientName`, `db`, `poolSize`, `dialTimeout`, `readTimeout`, `writeTimeout`). Implements `L2StoreEngine` (`Qualifier:"redis"`) and `NativePubSubProvider` (native `PUBLISH`/`SUBSCRIBE` `messaging.PubSub` reusing the store's client). Supports `RedisConfigOverride` and `RedisTLSConfigProvider` Beams. Uses per-key pipelined `DEL` for cluster safety and treats PTTL `-2` / `0` as expired misses.
- **Valkey (`pkg/l2/drivers/valkey`)**: `rays.cache.l2.valkey.<instance>` (`host`, `port`, `addrs`, `username`, `password`, `clientName`, `db`). Implements `L2StoreEngine` (`Qualifier:"valkey"`) and `NativePubSubProvider` (native `PUBLISH`/`SUBSCRIBE` `messaging.PubSub` reusing the store's client via `Dedicate()` + `SetPubSubHooks`). Supports `ValkeyConfigOverride` and `ValkeyTLSConfigProvider` Beams. Normalizes positive sub-millisecond TTLs to `1ms` for `PX`.
- **Memcached (`pkg/l2/drivers/memcache`)**: `rays.cache.l2.memcache.<instance>` (`host`, `port`, `servers`, `timeout`, `maxIdleConns`). Implements `L2StoreEngine` (`Qualifier:"memcache"`). Supports `MemcacheConfigOverride`. Deterministically hashes unsafe or `>250`-byte keys, converts `>30d` TTLs to Unix timestamps, and seeds missing generation records with random 60-bit non-zero seeds via atomic `Add`.
- **Olric (`pkg/l2/drivers/olric`)**: `rays.cache.l2.olric.<instance>` supporting both `mode: client` (default: `host`, `port`, `addrs`, `dmap`, `metaDmap`, `password`, `dialTimeout`, `readTimeout`, `writeTimeout`, `poolSize`, `minIdleConns`, `maxRetries`, `routingTableFetchInterval`) and `mode: embedded` (`environment`, `configFile`, `bindAddr`, `bindPort`, `memberlistBindAddr`, `memberlistBindPort`, `peers`, `replicaCount`, `partitionCount`, `logLevel`, `startTimeout`, `shutdownTimeout`). Implements `L2StoreEngine` (`Qualifier:"olric"`) and `NativePubSubProvider` (Olric cluster-wide `PUBLISH`/`SUBSCRIBE` `messaging.PubSub`, pinning to local node in embedded mode). Supports `OlricConfigOverride`, `OlricEmbeddedConfigOverride`, and `OlricTLSConfigProvider` Beams. Deterministically hashes empty, `>255`-byte, or prefix-colliding keys (`ol:sha256:<hex>`), clamps positive sub-millisecond TTLs to `1ms`, and converts Olric Unix-ms expiry timestamps into remaining TTLs.
- **OpenTelemetry (`pkg/contrib/otel`)**: Reads `rays.cache.otel.{withoutMetrics,withoutTraces}`. Records `rays.cache.{hits,misses,sets,evictions,deletes,clears,l2.errors}` counters and attaches span events to recording spans (falling back to short spans for non-recording contexts).

---

## 7. Repository Caching (`pkg/repo`)

Designed to be embedded by `rays-orm` and `rays-data-mongo`:
- **Opt-in marker**: Embed `Cacheable` parsed via Rays `DefaultTypeCache.BindAnnotationForInterface[Cacheable]` (supporting direct Go tags, `@:"..."` shorthand, `${path:default}` placeholders, and direct YAML config objects `@:"${app.cache.users}"`) with optional properties: `Name`, `QueryRegion`, `L2`, `TTL` (`gte=0`), `TTI` (`gte=0`), `L1Only`, `TxAware` (default `true`), `CacheNil`, `CloneMode` (default `AUTO`), `SaveMode` (default `AUTO`: updates entity cache immediately outside transactions and invalidates entity keys on `AfterCommit` inside transactions; `UPDATE` always sets captured snapshots; `INVALIDATE` always deletes entity keys).
- **Field directives** in `@:"..."` struct tag, parsed via Rays `DefaultTypeCache.BindMember` (strict PascalCase parameter names matching Go exported struct fields and `Cacheable` tags; explicit `Name=...` is required; `${path:default}` placeholders and direct YAML config objects `@:"Cache${...}{...}"` are supported; multiple directives in `@:"..."` are comma-separated):
  - `@:"Cache{Name=...,TTL=2m,TTI=30s,CacheNil=true,L1Only=true,Region=...,Key=...,BypassTx=true}"` (also supports PascalCase bare boolean flags `L1Only`, `CacheNil`, `BypassTx`, `Skip`, `Evict`, `EvictAll`; `TTL`/`TTI` validated `gte=0`)
  - `@:"CacheSkip"` (or `@:"Cache{Skip=true}"`)
  - `@:"CacheEvict{Name=...,Key=...,Region=...,All=true,BypassTx=true}"` (repeatable on a single field, e.g. `@:"CacheEvict{Key=Q1},CacheEvict{Key=Q2}"`; also supports bare flags `All`, `BypassTx`)
  - Syntax errors (e.g. unclosed braces, empty entries), validation failures, and conflicting directives (`CacheSkip` + `Cache`, `CacheSkip` + `CacheEvict`, `Cache` + `CacheEvict`, or `Cache{Skip,Evict}` / `Cache{Skip,EvictAll}`) fail fast with `CacheTagError` (wrapping Rays's underlying `AnnotationTagError` / `ValidationError` when applicable).
- **`RepositoryCache[T, K]`**:
  - `FindById`, `ExistsById`, `Save`, `SaveAll`, `Delete`, `DeleteById`, `InvalidateQueries`, `InvalidateAll`.
  - Captures deep-copied entity snapshots and IDs before deferring callbacks so caller mutations cannot corrupt queued cache writes.
  - Always attempts `InvalidateQueries` even if entity-cache sync errors.
- **`WrapQueryFunc`**:
  - Automatically bypasses caching for functions accepting dynamic query-func parameters or returning `Stream[T]`.
  - Uses lossless raw storage for L1-only query regions and typed wire encoding for L2-enabled query regions (treating incompatible L2 payloads as misses).
  - Guarantees single execution of `baseFn` across cancellation fallbacks and propagates original query panics to all joined singleflight callers.
- **Transactions (`CacheTransactionProvider`)**:
  - Bypasses cache reads while `txManager.IsActive()`.
  - Registers deferred cache mutations/invalidations via `TransactionManager.AfterCommit`, so cache updates execute in FIFO order during `TransactionManager.End()` strictly after every enlisted backing `TransactionProvider` has committed and ended, and are automatically discarded on rollback or commit failure.
  - Reports deferred cache errors via the installed error handler (or `TransactionManager`'s post-commit hook logger when no handler is set) without turning a committed DB transaction into a commit failure.

---

## 8. Cross-Instance Invalidation (`InvalidationBus` & `rays/pkg/messaging`)

- `InvalidationBus` (`Publish` / `Subscribe` / `Close`) broadcasts local writes/deletes/clears (and optionally evictions/expirations) across instances.
- `cache.MessagingInvalidationBus` implements `InvalidationBus` on top of any `rays/pkg/messaging.PubSub` using `messaging.WithBroadcast()`, `messaging.WithSubscriberID(instanceID)`, and `messaging.DefaultMarshaler()` (JSON), dropping malformed payloads with a warning log and closing its own subscriptions without closing borrowed broker clients.
- L2 drivers with native pub/sub (Redis, Valkey, and Olric) implement optional `NativePubSubProvider` (`PubSub() messaging.PubSub`) returning a broadcast-only `messaging.PubSub` (rejecting `WithConsumerGroup`).
- `DefaultCacheManager.ResolveInvalidationBus` resolves buses per cache according to `invalidation.mode`:
  - `AUTO` *(default)*: custom `InvalidationBus` Beam → L2 `NativePubSubProvider` (skipped for `L1Only` caches) → Rays `messaging.MessagingProvider` (`invalidation.broker`, default `"default"`) → disabled if none.
  - `NATIVE`: requires an attached `L2Store` implementing `NativePubSubProvider` (fails fast with `CacheConfigError` on Memcached or `L1Only`).
  - `MESSAGING`: requires a Rays `messaging.MessagingProvider` (fails fast with `CacheConfigError` if absent).
  - `NONE`: disables invalidation for the cache.
- Managed `MessagingInvalidationBus` instances are deduplicated per `(transport, topic)` (default topic `<keyPrefix>:invalidation`, overridable via `invalidation.topic`), subscribed once to `DefaultCacheManager.ApplyRemoteInvalidation`, and closed before L2 stores during `DefaultCacheManager.Close()`. Transient `Subscribe` failures follow `FailMode` (`FAIL_OPEN` logs warning & continues without bus; `FAIL_CLOSED` returns error), while configuration errors always fail fast.
- `DefaultCacheManager.ApplyRemoteInvalidation` ignores self-echoes (`event.InstanceID == m.instanceID`), routes by `CacheName` (or all caches when empty), and each `TieredCache` validates `event.KeyPrefix` before evicting L1 / invalidating L2 generation.

---

## 9. Quality Gates & Developer Commands

All changes **must** satisfy:
- **Exact 100.0% statement coverage** across root and all 5 sub-modules (`scripts/check-coverage.awk`).
- **0 `golangci-lint` issues** (`.golangci.yml`, including `fieldalignment`, `gocritic`, `revive`, `gosec`, `errcheck`, `exhaustive`, `ginkgolinter`).
- **Clean `GOWORK=off` module & build checks** across all 6 Go modules.

```bash
make pre-commit       # go fmt + go fix across all 6 modules
make check            # vet, fmt-check, fix-check, mod-check (GOWORK=off), lint, test (100% coverage + -race)
make build-check      # standalone GOWORK=off build across all 6 modules
make clean            # remove coverage artifacts

# Optional integration tests against local Redis / Valkey / Memcached / Olric:
(cd pkg/l2/drivers/redis && go test -race -tags=integration ./...)
(cd pkg/l2/drivers/valkey && go test -race -tags=integration ./...)
(cd pkg/l2/drivers/memcache && go test -race -tags=integration ./...)
(cd pkg/l2/drivers/olric && go test -race -tags=integration ./...)
```
