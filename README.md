# BeamFoundry Rays Cache

[![Go Version](https://img.shields.io/badge/Go-1.27+-00ADD8?style=flat&logo=go)](https://golang.org)
[![codecov](https://codecov.io/gh/BeamFoundry/rays-cache/graph/badge.svg)](https://codecov.io/gh/BeamFoundry/rays-cache)

**This is an extract of the full documentation available at [rays.bfdy.dev](https://rays.bfdy.dev/rays-cache/).**

**Rays Cache** is the official tiered caching library for the **BeamFoundry Rays** IoC container.
It provides a type-safe, sharded in-process **L1** cache with **17 built-in eviction policies**, optional distributed **L2** backends (Redis, Valkey, Memcached, Olric), repository caching (`@:"Cache{...}"` struct tags & Rays transaction awareness for `rays-orm` and `rays-data-mongo`), OpenTelemetry observability, and cross-instance L1 invalidation (via Redis/Valkey/Olric native Pub/Sub or Rays `pkg/messaging`).

## Core Architectural Features

1. **Tiered L1 + L2 Engine (`Cache[K, V]`):** Sharded local L1 memory cache paired with an optional remote `L2Store`, supporting `WRITE_THROUGH`, `WRITE_AROUND`, and batched `WRITE_BEHIND` modes, `FAIL_OPEN` / `FAIL_CLOSED` resilience, singleflight thundering-herd protection, negative caching, TTL/TTI + jitter, cost-bounded eviction (`Weigher`), and O(1) generation-based `Clear()`.
2. **17 Built-in L1 Eviction Policies:** `SIEVE` (default), `FIFO`, `LIFO`, `RANDOM`, `LRU`, `MRU`, `TLRU`, `CLOCK`, `CLOCK_PRO`, `LFU`, `LFUDA`, `SLRU`, `TWO_Q`, `ARC`, `CAR`, `W_TINYLFU`, and `S3_FIFO`, plus custom policy registration (`RegisterCustomPolicy` / `WithEvictionPolicy`).
3. **Zero-Bloat Optional Sub-Modules:** Heavy client SDKs live in independent Go modules so core users pull zero driver or OTel dependencies:
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis` (`go-redis/v9`: single node, Sentinel, Cluster)
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey` (`valkey-go`)
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache` (`gomemcache`)
   - `github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric` (`olric-data/olric`: client-server & embedded member modes)
   - `github.com/BeamFoundry/rays-cache/pkg/contrib/otel` (OpenTelemetry metrics & trace events)
4. **Repository Caching (`pkg/repo`):** Opt-in `Cacheable` marker interface, Rays-style `@:"Cache{...}"` / `@:"CacheSkip"` / `@:"CacheEvict{...}"` struct tags on derived query fields, entity CRUD synchronization (`RepositoryCache[T, K]`), and Rays `TransactionManager` awareness (bypassing cache reads inside active transactions, deferring cache updates until commit, discarding on rollback).
5. **Cross-Instance Invalidation (`InvalidationBus` & `rays/pkg/messaging`):** Per-cache `AUTO` / `NATIVE` / `MESSAGING` / `NONE` invalidation modes backed by `MessagingInvalidationBus`, using native Redis/Valkey/Olric Pub/Sub by default or falling back to Rays `MessagingProvider` (for Memcached, L1-only, or custom brokers), with self-echo suppression (`InstanceID`) and key-prefix filtering.

### Simplifying with Dot Imports

Just like the core Rays framework, dot-importing the core packages keeps cache definitions clean and readable:

```go
import (
    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
    . "github.com/BeamFoundry/rays-cache/pkg/core"
    "github.com/BeamFoundry/rays-cache/pkg/cache"
)
```

## Quickstart

### 1. Install

```bash
go get github.com/BeamFoundry/rays-cache
```

Optionally install any L2 driver or OpenTelemetry sub-module you need:

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric
go get github.com/BeamFoundry/rays-cache/pkg/contrib/otel
```

### 2. Enable Auto-Configuration in `main.go`

Blank-import `rays-cache` (and any optional L2/OTel sub-modules) alongside `rays`:

```go
package main

import (
    "os"

    "github.com/BeamFoundry/rays"
    _ "github.com/BeamFoundry/rays-cache"
    // Optional sub-modules (uncomment after installing via go get):
    // _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis"
    // _ "github.com/BeamFoundry/rays-cache/pkg/contrib/otel"
)

func main() {
    if err := rays.ApplicationContext().Run(); err != nil {
        os.Exit(1)
    }
}
```

### 3. Configure in `application.yaml`

```yaml
rays:
  cache:
    keyPrefix: "myapp:cache"
    defaults:
      policy: SIEVE
      maxEntries: 10000
      ttl: 5m
      writeMode: WRITE_THROUGH
      failMode: FAIL_OPEN
    l2:
      redis:
        primary:
          host: 127.0.0.1
          port: 6379
    caches:
      users:
        policy: W-TINYLFU
        maxEntries: 50000
        ttl: 10m
        l2:
          provider: "redis:primary"
          ttl: 30m
```

### 4. Use a Typed Cache in Any Rays Service

Use `cache.CacheRefs` + `cache.CacheRef[K, V]` for declarative injection, or `cache.GetCache[K, V](mgr, "users")` programmatically:

```go
type UserService struct {
    Service
    cache.CacheRefs

    users cache.CacheRef[string, *User] `@:"Cache{Name=users,TTL=${app.cache.users.ttl:10m}}"`
}

var _, _ = any(&UserService{}).(Stereotype)

func (s *UserService) GetUser(ctx context.Context, id string) (Optional[*User], Error) {
    return s.users.Cache().GetOrLoad(ctx, id, func(ctx context.Context) (Optional[*User], Error) {
        return s.loadUserFromDB(ctx, id)
    })
}
```

### 5. Standalone Usage (Without Rays Container)

```go
c, err := cache.NewCache[string, *User](
    "users",
    WithConfig[string, *User](CacheConfig{
        Policy:     EvictionPolicies.S3_FIFO,
        MaxEntries: 10000,
        Shards:     4,
        TTL:        5 * time.Minute,
        CloneMode:  CloneModes.AUTO,
    }),
)
if err != nil {
    return err
}
defer c.Close()
```

## Built-in Eviction Policies

| Policy | YAML Name(s) | Summary |
| :--- | :--- | :--- |
| **SIEVE** *(default)* | `SIEVE` | Simple, scan-resistant, low-overhead clock-like queue (NSDI'24) |
| **S3-FIFO** | `S3_FIFO`, `S3-FIFO` | Small/Main/Ghost FIFO queues with 2-bit counters (SOSP'23) |
| **W-TinyLFU** | `W_TINYLFU`, `W-TINYLFU` | 1% Window LRU + 4-bit Count-Min Sketch + Doorkeeper + SLRU Main |
| **LRU** | `LRU` | Least Recently Used |
| **MRU** | `MRU` | Most Recently Used |
| **TLRU** | `TLRU` | Time-Aware LRU (evicts already-expired entries first, otherwise LRU) |
| **FIFO** | `FIFO` | First-In First-Out |
| **LIFO** | `LIFO` | Last-In First-Out |
| **Random** | `RANDOM` | Uniform random victim selection |
| **CLOCK** | `CLOCK` | Second-chance circular buffer with reference bit |
| **CLOCK-Pro** | `CLOCK_PRO`, `CLOCK-PRO` | Adaptive hot/cold/ghost three-hand Clock |
| **LFU** | `LFU` | O(1) frequency buckets with LRU tie-breaking |
| **LFUDA** | `LFUDA` | LFU with Dynamic Aging (prevents cache pollution by stale hot keys) |
| **SLRU** | `SLRU` | Segmented LRU (probationary + 80% protected segments) |
| **2Q** | `TWO_Q`, `2Q` | Two-Queue (FIFO `A1in`, ghost `A1out`, LRU `Am`) |
| **ARC** | `ARC` | Adaptive Replacement Cache (`T1`/`T2` + `B1`/`B2` ghosts) |
| **CAR** | `CAR` | Clock with Adaptive Replacement |

Custom policies can be registered globally via `eviction.RegisterCustomPolicy(name, factory)` or injected per cache via `WithEvictionPolicy(policy)`.

## Repository Caching (`pkg/repo`)

Repositories in `rays-orm` and `rays-data-mongo` opt in by embedding `Cacheable` and optionally annotating derived query fields with `@:"Cache{...}"`, `@:"CacheSkip"`, or (repeatable) `@:"CacheEvict{...}"` — all powered by Rays declarative annotation binding (`${path:default}` placeholders, direct YAML config objects, and validation):

```go
type UserRepository struct {
    Cacheable `Name:"users" TTL:"${app.cache.users.ttl:5m}" L2:"redis:primary" TxAware:"true"`

    findByEmail  func(string) Optional[*User] `@:"Cache{TTL=2m,CacheNil=true}"`
    findByStatus func(string) []*User         `@:"Cache{TTL=30s,L1Only=true}"`
    liveCount    func() int64                 `@:"CacheSkip"`
    evictUser    func(string) Error           `@:"CacheEvict{Key=findByEmail},CacheEvict{Key=findByStatus}"`
}
```

- **Entity methods (`FindById`, `ExistsById`, `Save`, `SaveAll`, `Delete`, `DeleteById`)** are coordinated via `repo.RepositoryCache[T, K]`, keeping the entity cache and linked query regions consistent.
- **Derived queries** are wrapped via `rc.WrapQueryFunc(&field, baseFn)` (dynamic query-func arguments and `Stream[T]` results automatically bypass caching).
- **Transaction awareness (`TxAware:"true"`, default):** Inside an active Rays transaction, cache reads bypass to the database and cache writes/invalidations are queued and applied only on commit (and discarded on rollback).

## Testing Utilities (`pkg/testing`)

`github.com/BeamFoundry/rays-cache/pkg/testing` provides deterministic test doubles:
- `FakeClock` — manually advance time for deterministic TTL, TTI, and jitter assertions. Note that `FakeClock` does not drive the background janitor's real `time.Ticker`: type-assert the cache returned by `cache.NewCache` and call `c.(*cache.TieredCache[K, V]).SweepExpired(ctx)` directly for sleep-free expiration tests, or wait on the real ticker when testing automatic janitor sweeps.
- `FakeL2Store` — in-memory `L2Store` with TTL reporting and per-operation error injection.
- `RecordingInvalidationBus` — captures published `InvalidationEvent`s and optionally fans them out across peer managers.
- `RecordingEventListener` — records every `CacheEvent` for assertions.

## Documentation

Full guides are available in [docs/content/docs](docs/content/docs) and published at [https://rays.bfdy.dev/rays-cache/](https://rays.bfdy.dev/rays-cache/).
