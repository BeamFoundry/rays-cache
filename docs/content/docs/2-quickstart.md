---
title: "Quickstart & Setup"
weight: 2
---

# Quickstart & Setup

## 1. Installation

Add the core module to your Go 1.27+ project:

```bash
go get github.com/BeamFoundry/rays-cache
```

Install any optional L2 driver or OpenTelemetry sub-module you need:

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache
go get github.com/BeamFoundry/rays-cache/pkg/contrib/otel
```

## 2. Bootstrap in `main.go`

Underscore-import `rays-cache` (and any optional sub-modules) alongside `rays`. This registers the default embedded `rays.cache` YAML configuration, auto-configures `CacheManager`, and hooks graceful shutdown (`PreDestroy`) for L1 janitors, write-behind flush workers, and L2 client connections:

```go
package main

import (
    "os"

    "github.com/BeamFoundry/rays"
    _ "github.com/BeamFoundry/rays-cache"
    // Optional sub-modules (uncomment after installing via go get):
    // _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis"
    // _ "github.com/BeamFoundry/rays-cache/pkg/contrib/otel"
    _ "myapp/services"
)

func main() {
    if err := rays.ApplicationContext().Run(); err != nil {
        os.Exit(1)
    }
}
```

## 3. Declarative Injection with `CacheRef`

Embed `cache.CacheRefs` in any Rays `Service` or `Component`, then declare `cache.CacheRef[K, V]` fields annotated with `@:"Cache{...}"`:

```go
package services

import (
    "context"

    "github.com/BeamFoundry/rays-cache/pkg/cache"
    . "github.com/BeamFoundry/rays/pkg/core"
    . "github.com/BeamFoundry/rays/pkg/lang"
)

type User struct {
    ID   string
    Name string
}

type UserService struct {
    Service
    cache.CacheRefs

    users    cache.CacheRef[string, *User] `@:"Cache{Name=users,TTL=5m}"`
    sessions cache.CacheRef[string, string] `@:"Cache{Name=sessions,TTI=15m,L1Only=true}"`
}

var _, _ = any(&UserService{}).(Stereotype)

func (s *UserService) GetUser(ctx context.Context, id string) (Optional[*User], Error) {
    return s.users.Cache().GetOrLoad(ctx, id, func(ctx context.Context) (Optional[*User], Error) {
        // Called only on L1 + L2 miss; concurrent misses for the same id coalesce automatically.
        return OptionalOf(&User{ID: id, Name: "Alice"}), nil
    })
}
```

Supported `@:"Cache{...}"` options on `CacheRef` fields (parsed via Rays `DefaultTypeCache.BindMember`, matching Rays `@:"Inject{...}"` PascalCase conventions):
- `Name=<cacheName>` (defaults to the Go field name if `@:"Cache"` is used without `Name`)
- `TTL=<duration>` (e.g., `TTL=5m`, must be `>= 0`)
- `TTI=<duration>` (e.g., `TTI=1m`, must be `>= 0`)
- `L1Only=true|false` (or bare `L1Only`, e.g. `@:"Cache{Name=sessions,L1Only}"`)

Because `CacheRef` binding uses Rays declarative annotations, you can also reference YAML configuration values with `${path:default}` placeholders or bind an entire YAML config object directly:

```go
type UserService struct {
    Service
    cache.CacheRefs

    users    cache.CacheRef[string, *User] `@:"Cache{Name=${app.users.cache:users},TTL=${app.users.ttl:5m}}"`
    sessions cache.CacheRef[string, string] `@:"Cache${app.sessions.cache}{L1Only}"`
}
```

`BindCacheRefs` validates all `CacheRef` tags in a first pass before resolving or registering any cache, so a malformed tag on any field leaves the service and `CacheManager` untouched.

## 4. Programmatic Resolution via `CacheManager`

Inject `CacheManager` directly and call `cache.GetCache[K, V]`:

```go
type ProductService struct {
    Service

    cacheMgr CacheManager `@:"Inject"`
    products Cache[int64, *Product]
}

var _, _ = any(&ProductService{}).(Stereotype)

func (s *ProductService) PostConstruct() Error {
    c, err := cache.GetCache[int64, *Product](
        s.cacheMgr,
        "products",
        WithWeigher(WeigherFunc[int64, *Product](func(_ int64, p *Product) int64 {
            return int64(len(p.Name) + 64)
        })),
    )
    if err != nil {
        return err
    }
    s.products = c
    return nil
}
```

`GetCache` returns the existing cache if `"products"` is already registered (verifying both generic `[K, V]` types and L1-only compatibility), or constructs and registers a new one using `rays.cache.caches.products` merged over `rays.cache.defaults`.

## 5. Standalone Usage (No Container)

You can also instantiate a `TieredCache[K, V]` directly without Rays:

```go
cfg := DefaultCacheConfig()
cfg.Policy = EvictionPolicies.W_TINYLFU
cfg.MaxEntries = 20000
cfg.Shards = 4
cfg.TTL = 10 * time.Minute
cfg.CloneMode = CloneModes.AUTO

c, err := cache.NewCache[string, *User]("users", WithConfig[string, *User](cfg))
if err != nil {
    return err
}
defer c.Close()

_ = c.Set(ctx, "u-1", &User{ID: "u-1", Name: "Alice"}, WithTTL(2*time.Minute))
opt, _ := c.Get(ctx, "u-1")
```

## 6. Batch Operations

`Cache[K, V]` supports bulk operations that batch L2 round-trips (`MGET`/pipeline `GET`, pipeline `SET`, per-key pipelined `DEL`):

```go
_ = c.SetMany(ctx, map[string]*User{
    "u-1": {ID: "u-1", Name: "Alice"},
    "u-2": {ID: "u-2", Name: "Bob"},
})

found, err := c.GetMany(ctx, []string{"u-1", "u-2", "u-3"})
_ = c.DeleteMany(ctx, []string{"u-1", "u-2"})
```
