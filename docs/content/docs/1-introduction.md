---
title: "Introduction & Architecture"
weight: 1
---

# Introduction & Architecture

**Rays Cache** (`github.com/BeamFoundry/rays-cache`) provides a unified, type-safe caching layer for applications built with the **BeamFoundry Rays** IoC container — powering both standalone application caches (`Cache[K, V]`) and repository-level caching for **Rays ORM** and **Rays Data Mongo**.

## Tiered L1 + L2 Architecture

Every named cache is backed by a `TieredCache[K, V]` that pairs a fast, in-process **L1** sharded memory store with an optional remote **L2** backend (Redis, Valkey, Memcached, Olric, or a custom `L2Store`):

```
                    +-------------------------------------+
                    |      Application / Repository       |
                    +------------------+------------------+
                                       |
                                       v
                    +------------------+------------------+
                    |         TieredCache[K, V]           |
                    |  - Singleflight miss coalescing     |
                    |  - Value cloning (AUTO / DEEP / ..) |
                    |  - Negative caching & TTL jitter    |
                    +-----+-------------------------+-----+
                          |                         |
                          v                         v
              +-----------+-----------+   +---------+---------+
              |      Sharded L1       |   |  Optional L2Store |
              |  17 Eviction Policies |   |  Redis / Valkey / |
              |  Entry & Cost bounds  |   |  Memcached / Olric|
              +-----------------------+   +-------------------+
                          |
                          v
              +-----------+-----------+
              |    InvalidationBus    |  (optional peer coherency)
              +-----------------------+
```

### Key Design Principles

1. **Type-Safe Generics (`Cache[K comparable, V any]`):** Keys and values are strongly typed at compile time. `DefaultKeyEncoder` encodes concrete primitive keys compactly (for example, `int(1)` and `string("1")` both encode to `"1"`), while interface-typed keys, named primitives, and composite structs include runtime type identity. When sharing an L2 backend across caches with different concrete key types, use distinct cache names/prefixes or a custom `KeyEncoder`.
2. **Thundering-Herd Protection:** Concurrent `GetOrLoad` calls for the same key coalesce via an internal singleflight group. A per-key and namespace revision fence ensures a slow load cannot repopulate entries invalidated by a concurrent `Delete` or `Clear`.
3. **Zero-Bloat Multi-Module Design:** The core module depends only on Rays and lightweight serialization packages. Heavy L2 client SDKs and OpenTelemetry live in independent Go sub-modules:
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis`
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey`
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache`
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric`
   - `github.com/BeamFoundry/rays-cache/pkg/contrib/otel`
4. **O(1) Distributed `Clear()`:** Instead of scanning and deleting keys on L2 (`KEYS` / `SCAN`), `TieredCache` embeds a per-cache generation counter into physical L2 keys. When `BumpGeneration` succeeds, old L2 keys become unreachable immediately on the clearing instance; under `FAIL_OPEN`, if `BumpGeneration` fails, the remote generation state is unknown (it may or may not have advanced on L2) and `Clear()` records the L2 error and returns `nil` without advancing the local generation (use `FAIL_CLOSED` if remote clear failures must return an error). On peer instances, prompt L1 eviction requires `InvalidationBus` delivery of the `CLEAR` event — otherwise L1 hits continue serving cached entries until L1 expiration or eviction, and peers only observe the new generation on demand when an L2 operation triggers a `l2.genRefreshTtl` refresh. Old L2 entries with a positive effective TTL expire naturally (when `l2.ttl: 0s`, L2 falls back to the L1 `ttl`); entries written with both `l2.ttl: 0s` and `ttl: 0s` (or `WithTTL(0)`) do not expire automatically and may remain in L2 until evicted or cleaned up by the backend.
5. **Graceful Degradation:** With `FAIL_OPEN` (default), L2 timeouts or outages never break application requests — reads fall through to the loader and L1 continues serving traffic while L2 errors are counted and reported to listeners.

## Package Overview

| Package | Purpose |
| :--- | :--- |
| `github.com/BeamFoundry/rays-cache` | Blank-import entrypoint registering default YAML config, `CacheManager`, and graceful shutdown hooks |
| `pkg/core` | `Cache[K, V]`, `CacheManager`, `EvictionPolicy[K]`, `L2Store`, `Codec`, `Weigher`, `Copier`, `KeyEncoder`, `CacheEventListener`, `InvalidationBus`, `CacheConfig`, enums, and functional options |
| `pkg/eviction` | 17 built-in L1 eviction policies and custom policy registry |
| `pkg/codec` | JSON, Gob, Msgpack, and CBOR codecs with optional GZIP compression |
| `pkg/cache` | `TieredCache[K, V]`, sharded L1, write-behind worker, value cloner, `DefaultCacheManager`, `GetCache`, and `CacheRef` |
| `pkg/repo` | `Cacheable` marker, `@:"Cache{...}"` tag parser, `RepositoryCache[T, K]`, `WrapQueryFunc`, and `CacheTransactionProvider` |
| `pkg/testing` | Deterministic test doubles (`FakeClock`, `FakeL2Store`, `RecordingInvalidationBus`, `RecordingEventListener`) |

## Dot-Import Convention

Following standard BeamFoundry Rays style, dot-importing the core packages keeps application code concise:

```go
import (
    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-cache/pkg/core"
    "github.com/BeamFoundry/rays-cache/pkg/cache"
)
```
