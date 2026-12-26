---
title: "Repository Caching & Transactions"
weight: 6
---

# Repository Caching & Transactions

`github.com/BeamFoundry/rays-cache/pkg/repo` provides the repository caching engine designed for **Rays ORM** (`rays-orm`) and **Rays Data Mongo** (`rays-data-mongo`), as well as any custom `[T, K]` repository.

## 1. Opting In with `Cacheable`

Embed `Cacheable` in a repository struct to opt in to entity and query caching. Repositories without `Cacheable` incur zero caching overhead.

```go
type UserRepository struct {
    // Repository base (e.g. OrmRepository[User, int64] or MongoRepository[User, string])
    Cacheable `Name:"users" TTL:"5m" L2:"redis:primary" TxAware:"true" CloneMode:"AUTO"`

    findByEmail  func(string) Optional[*User] `@:"Cache{TTL=2m,CacheNil=true}"`
    findByRole   func(string) []*User         `@:"Cache{TTL=30s,L1Only=true}"`
    liveCount    func() int64                 `@:"CacheSkip"`
    evictByEmail func(string) Error           `@:"CacheEvict{Key=findByEmail}"`
    resetAll     func() Error                 `@:"CacheEvict{All=true}"`
}
```

`Cacheable` is parsed via Rays `DefaultTypeCache.BindAnnotationForInterface[Cacheable]`, so all three declarative annotation forms are supported and can be combined:
- **Direct Go struct tags**: ``Cacheable `Name:"users" TTL:"5m" L2:"redis:primary" TxAware:"true"` ``
- **Unified `@` shorthand**: ``Cacheable `@:"Name=users,TTL=5m,TxAware,CloneMode=AUTO"` ``
- **YAML placeholders & direct config objects**: ``Cacheable `@:"${app.cache.users}" TTL:"${app.cache.users.ttl:5m}"` ``

### `Cacheable` Struct Tags

| Tag | Default | Description |
| :--- | :--- | :--- |
| `Name` | Lowercase entity/repo name | Entity cache name (also looks up `rays.cache.caches.<Name>` in YAML) |
| `QueryRegion` | `<Name>.queries` | Default query cache region name |
| `L2` | *(from YAML)* | L2 provider override (e.g. `"redis:primary"`) |
| `TTL` | *(from YAML)* | Default TTL for entity & query caches |
| `TTI` | *(from YAML)* | Default sliding TTI |
| `L1Only` | `false` | Force L1-only operation even if YAML configures an L2 provider |
| `TxAware` | `true` | Enable Rays `TransactionManager` read bypass & post-commit deferral |
| `CacheNil` | `false` | Enable negative caching (`OptionalEmpty` / `nil`) by default |
| `CloneMode` | `AUTO` | L1 value isolation mode (`NONE`, `AUTO`, `DEEP_COPY`, `CODEC`) |
| `SaveMode` | `AUTO` | Entity-cache write mode on `Save`/`SaveAll`: `AUTO` (default — warms cache via `Set` outside transactions, invalidates via `Delete` on `AfterCommit` inside transactions so delayed post-commit hooks cannot resurrect stale/deleted entities), `UPDATE` (always `Set` captured snapshot), or `INVALIDATE` (always `Delete` entity keys) |

## 2. Field-Level `@:"Cache{...}"` Tag Directives

Derived query fields are parsed via Rays `DefaultTypeCache.BindMember`, using the same PascalCase `@:"Directive{Key=Value,...}"` syntax as Rays `@:"Inject{...}"` and `Cacheable` tags. All directive values support `${path:default}` config placeholders and direct YAML config object binding (e.g. `@:"Cache${app.cache.queries.byEmail}{CacheNil}"`). Multiple directives in the same `@` tag are comma-separated (e.g. `@:"Inject,Cache{TTL=1m}"`).

### `@:"Cache{...}"`
Configures caching for a query function field:
- `Name=<name>` — custom query cache name (must use explicit `Name=...`)
- `TTL=<duration>` — per-query TTL override (e.g. `TTL=2m`, must be `>= 0`)
- `TTI=<duration>` — per-query TTI override (must be `>= 0`)
- `CacheNil=true|false` (or bare `CacheNil`) — cache `nil` / `OptionalEmpty` misses
- `L1Only=true|false` (or bare `L1Only`) — store this query strictly in L1. When no explicit `Region` (or `Name`) is specified on a repository that uses L2, the query is automatically isolated into a dedicated `<QueryRegion>.l1` region; if an explicit `Region` is specified, that region is used as-is and initialization returns an incompatibility error if that region already has L2 enabled (use a distinct region name for explicitly named L1-only queries).
- `Region=<name>` — custom query cache region name
- `Key=<name>` — logical key prefix (defaults to the Go field name)
- `BypassTx=true|false` (or bare `BypassTx`) — bypass transaction read-skipping for this field
- `Skip=true` / `Evict=true` / `EvictAll=true` (or bare `Skip`, `Evict`, `EvictAll`) — switch mode inline

### `@:"CacheSkip"`
Disables caching for this field; calls always execute directly against the database.

### `@:"CacheEvict{...}"`
Turns the method into an eviction trigger (runs the underlying function first, then evicts if no error was returned). `@:"CacheEvict{...}"` is **repeatable** on the same field to evict multiple keys or regions in one call (e.g. `@:"CacheEvict{Key=findByEmail},CacheEvict{Key=findByRole,Region=users.roles}"`):
- `Name=<name>` — target query cache name
- `Key=<targetFieldKey>` — evicts the specific entry matching the target query key + call arguments. When no explicit `Region` (or `Name`) is supplied, eviction targets both the default query region and its implicit `.l1` region; when an explicit `Region` is supplied (e.g. `Region=users.queries`), eviction is limited to that region.
- `Region=<name>` — target query region for key-targeted eviction (ignored when `All=true`)
- `All=true` (or bare `All`) — always invokes `InvalidateAll`, clearing the entity cache and every linked query cache (even if `Region` is also specified)
- `BypassTx=true|false` (or bare `BypassTx`) — execute eviction immediately even during an active transaction

> Syntax errors (such as unclosed braces `@:"Cache{TTL=2m"` or empty entries), negative `TTL`/`TTI` values, unknown/non-PascalCase options, and conflicting directives on the same field (`@:"CacheSkip,Cache"`, `@:"Cache,CacheEvict"`, `@:"Cache{Skip,Evict}"`, etc.) fail fast at initialization with `CacheTagError`.

## 3. Integrating `RepositoryCache[T, K]`

Repository frameworks create a `RepositoryCache[T, K]` during `PostConstruct`:

```go
rc, err := repo.NewRepositoryCache[User, int64](
    reflect.TypeOf(parent),
    cacheManager,
    txManager,
    func(u *User) (int64, bool) {
        if u == nil || u.ID == 0 {
            return 0, false
        }
        return u.ID, true
    },
)
```

`NewRepositoryCache` returns `(nil, nil)` if `cacheManager == nil` or the struct does not embed `Cacheable`.

### Entity Operations
- `rc.FindById(id, loader)` — checks entity cache (singleflight `GetOrLoad`), bypassing during active transactions.
- `rc.ExistsById(id, loader)` — returns `true` immediately on entity cache hit, otherwise delegates to `loader`.
- `rc.Save(entity, saveFn)` / `rc.SaveAll(entities, saveFn)` — captures deep-copied snapshots and IDs after the DB write succeeds, updates the entity cache, and invalidates all linked query regions.
- `rc.Delete(entity, deleteFn)` / `rc.DeleteById(id, deleteFn)` — removes the entity key and invalidates all linked query regions.
- `rc.InvalidateQueries(ctx)` / `rc.InvalidateAll(ctx)` — manual region invalidation.

> Even if an entity-cache write/delete fails (e.g. under `FAIL_CLOSED`), `RepositoryCache` still attempts `InvalidateQueries` so query regions do not serve stale results.

### Wrapping Derived Query Functions

```go
wrappedFn, err := rc.WrapQueryFunc(&field, generatedBaseFn)
if err != nil {
    return err
}
```

Built-in safety rules in `WrapQueryFunc`:
- **Dynamic query functions & `Stream[T]`**: Methods accepting a `func` argument (such as GORM/Mongo dynamic query modifiers) or returning `Stream[T]` automatically bypass caching.
- **Lossless L1 vs Typed L2**: L1-only query caches store raw typed Go values directly (preserving unexported and `json:"-"` fields, as well as arbitrary strings). L2-enabled query caches serialize with a typed envelope and treat incompatible L2 payloads as cache misses rather than returning corrupted zero values.
- **Panic & Cancellation Safety**: `baseFn` executes at most once even under context cancellation races, and panics inside `baseFn` are propagated with their original panic value to every joined singleflight caller.

## 4. Rays Transaction Awareness (`CacheTransactionProvider`)

When `TxAware:"true"` (the default) and a Rays `TransactionManager` is active on the current goroutine:
1. **Reads (`FindById`, `ExistsById`, cached queries)** bypass the cache and hit the database directly so transactional isolation (read-your-own-writes, snapshot isolation) is preserved.
2. **Writes & Evictions (`Save`, `SaveAll`, `Delete`, `DeleteById`, `@:"CacheEvict"`)** capture immutable snapshots/IDs and register post-commit callbacks via `TransactionManager.AfterCommit`:
   - **Publication boundary (`End()`)**: Queued `AfterCommit` cache updates and invalidations execute in FIFO order during `TransactionManager.End()` — **strictly after** every enlisted backing database `TransactionProvider` has committed and ended (with `txManager.IsActive() == false` and request context preserved). `Commit()` alone does not run queued cache callbacks, so callers may observe stale cached values until `End()` runs. `Transactional()` automatically calls `End()` before returning; manual `Start()` / `Commit()` callers must call `End()` to publish updates. If a post-commit cache operation fails, the database transaction remains committed; when `CacheManager` has a logger configured, the repository's installed error handler logs the failure without duplicate logging, and when `CacheManager` has no logger, the error is returned to `TransactionManager`'s post-commit hook error logger.
   - **Rollback / Commit Failure**: All queued `AfterCommit` cache callbacks are automatically discarded on rollback or commit failure — including when a later provider's `Commit()` fails after an earlier provider already committed. In that partial-commit case, cached entries for the earlier provider's committed writes are not updated and may remain stale until their configured TTL expires or a later write updates them.
