---
title: "L2 Distributed Backends"
weight: 5
---

# L2 Distributed Backends

Any named cache can optionally pair its local sharded L1 with a shared **L2** backend.
L2 drivers live in independent Go sub-modules so you only pull the client SDK you use.

## How L1 + L2 Work Together

1. **Read (`Get` / `GetOrLoad`):** Checks L1 first. On an L1 miss, queries L2, deserializes via the configured `Codec` (and optional `GZIP`), and backfills L1 — clamping the L1 expiration to the remaining L2 TTL reported by the backend.
2. **Write (`Set` / `SetMany`):** Propagates to L2 according to `writeMode` (`WRITE_THROUGH`, `WRITE_AROUND`, or batched `WRITE_BEHIND`).
3. **Delete (`Delete` / `DeleteMany`):** Refreshes the current generation, removes from L1, cancels/waits for any pending write-behind batch for the key, and deletes from L2.
4. **O(1) Generation-Based `Clear()`:** Every physical L2 key embeds a namespace generation counter. `Clear()` atomically bumps the counter (`BumpGeneration`) on L2 so old keys become unreachable without expensive server-side scans; under `FAIL_OPEN`, if `BumpGeneration` fails, the remote generation state is unknown (it may or may not have advanced on L2) and `Clear()` records the L2 error and returns `nil` without advancing the local generation (use `FAIL_CLOSED` if remote clear failures must return an error). Each peer refreshes its cached generation **on demand** when an L2 operation runs after `l2.genRefreshTtl` (default `2s`) has elapsed — L1 hits do not check generation and refreshing generation does not clear existing L1 entries, so prompt peer L1 invalidation requires an `InvalidationBus` delivering `CLEAR` events (otherwise cached L1 entries can remain until L1 expiration or eviction).

## Provider Resolution Syntax

In YAML (`l2.provider`), specify either `<driver>` (resolves the `"primary"` instance) or `<driver>:<instance>`:

```yaml
rays:
  cache:
    caches:
      users:
        l2:
          provider: "redis:primary"
          ttl: 30m
          genRefreshTtl: 2s
      sessions:
        l2:
          provider: "valkey:sessions"
          ttl: 1h
```

---

## Redis (`pkg/l2/drivers/redis`)

Backed by `github.com/redis/go-redis/v9` (`UniversalClient` — supports standalone, Sentinel, and Cluster).

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis
```

```go
import _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/redis"
```

```yaml
rays:
  cache:
    l2:
      redis:
        primary:
          host: 127.0.0.1
          port: 6379
          db: 0
          username: ""
          password: ""
          clientName: "myapp"
          poolSize: 20
          dialTimeout: 5s
          readTimeout: 3s
          writeTimeout: 3s
        cluster:
          addrs:
            - "10.0.0.1:6379"
            - "10.0.0.2:6379"
        sentinel:
          masterName: "mymaster"
          addrs:
            - "10.0.0.10:26379"
            - "10.0.0.11:26379"
```

### Customization Hooks
Implement either interface as a Rays Beam to customize client options or TLS per instance:
- `redis.RedisConfigOverride`: `RedisConfigOverride(instance string, options *goredis.UniversalOptions)`
- `redis.RedisTLSConfigProvider`: `RedisTLSConfig(instance string) *tls.Config`

### Operational Notes
- `Get` and `GetMany` pipeline `GET` + `PTTL` to report remaining L2 TTL for accurate L1 backfill clamping; expired keys (`PTTL == -2` or `0`) are treated as misses.
- `Delete` pipelines single-key `DEL` commands so `DeleteMany` works seamlessly across Redis Cluster hash slots.
- **Native Pub/Sub Invalidation**: `Store` implements `NativePubSubProvider` (`PubSub() messaging.PubSub`) using standard `PUBLISH`/`SUBSCRIBE` over the store's client (reusing TLS, auth, and Sentinel/Cluster configuration automatically). Under default `invalidation.mode: AUTO`, caches backed by Redis automatically propagate L1 invalidations over Redis Pub/Sub.

---

## Valkey (`pkg/l2/drivers/valkey`)

Backed by the official `github.com/valkey-io/valkey-go` client.

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey
```

```go
import _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/valkey"
```

```yaml
rays:
  cache:
    l2:
      valkey:
        primary:
          host: 127.0.0.1
          port: 6379
          username: ""
          password: ""
          clientName: "myapp"
          db: 0
        cluster:
          addrs:
            - "10.0.0.1:6379"
            - "10.0.0.2:6379"
```

### Customization Hooks
- `valkey.ValkeyConfigOverride`: `ValkeyConfigOverride(instance string, options *vk.ClientOption)`
- `valkey.ValkeyTLSConfigProvider`: `ValkeyTLSConfig(instance string) *tls.Config`

### Operational Notes
- Positive sub-millisecond TTLs are normalized up to `1ms` before invoking `PX` so Valkey never rejects them as `PX 0`.
- `Delete` uses `DoMulti` with per-key `DEL` commands for full Valkey Cluster slot compatibility.
- **Native Pub/Sub Invalidation**: `Store` implements `NativePubSubProvider` (`PubSub() messaging.PubSub`) using standard `PUBLISH`/`SUBSCRIBE` over the store's client. Under default `invalidation.mode: AUTO`, caches backed by Valkey automatically propagate L1 invalidations over Valkey Pub/Sub.

---

## Memcached (`pkg/l2/drivers/memcache`)

Backed by `github.com/bradfitz/gomemcache/memcache`.

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache
```

```go
import _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/memcache"
```

```yaml
rays:
  cache:
    l2:
      memcache:
        primary:
          host: 127.0.0.1
          port: 11211
          timeout: 500ms
          maxIdleConns: 16
        pool:
          servers:
            - "10.0.0.1:11211"
            - "10.0.0.2:11211"
```

### Customization Hook
- `memcache.MemcacheConfigOverride`: `MemcacheConfigOverride(instance string, client *mc.Client)`

### Operational Notes
- **Key Safety**: Keys longer than 250 bytes or containing whitespace/control characters are deterministically hashed (`mc:sha256:<hex>`) consistently across all operations.
- **Expiration**: Relative TTLs up to 30 days are passed as seconds; longer TTLs are converted to bounded Unix timestamps per the Memcached protocol. Because Memcached's `GET` protocol does not return a key's remaining TTL, L1 backfill clamping does not apply to Memcached — a value backfilled shortly before L2 expiry stays in L1 for the configured L1 TTL and can outlive the L2 entry.
- **Generation Recovery**: When a generation key is missing/evicted in Memcached, the driver atomically seeds a fresh random 60-bit non-zero generation via `Add` so surviving entries from a previous generation are not re-exposed under generation `0`.
- **Cross-Instance Invalidation**: Memcached has no native Pub/Sub protocol. Under `invalidation.mode: AUTO`, caches backed by Memcached automatically fall back to a registered Rays `messaging.MessagingProvider` (e.g., Kafka, NATS, Redis Streams, or RabbitMQ via `rays-windmill`), or run locally if no `MessagingProvider` is configured.

---

## Olric (`pkg/l2/drivers/olric`)

Backed by `github.com/olric-data/olric` — supports both **client-server mode** (`ClusterClient` connecting to an external Olric cluster) and **embedded member mode** (an in-process Olric cluster member coordinated via HashiCorp Memberlist, requiring no external cache server).

```bash
go get github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric
```

```go
import _ "github.com/BeamFoundry/rays-cache/pkg/l2/drivers/olric"
```

```yaml
rays:
  cache:
    l2:
      olric:
        primary:
          mode: client             # "client" (default) or "embedded"
          host: 127.0.0.1
          port: 3320
          dmap: "rays-cache"       # DMap name for cache entries (default: "rays-cache")
          metaDmap: ""             # Optional separate DMap for generation counters (defaults to dmap)
          password: ""
          dialTimeout: 5s
          readTimeout: 3s
          writeTimeout: 3s
          poolSize: 20
          minIdleConns: 2
          maxRetries: 3
          routingTableFetchInterval: 1m
        cluster:
          mode: client
          addrs:
            - "10.0.0.1:3320"
            - "10.0.0.2:3320"
          dmap: "rays-cache"
          metaDmap: "rays-cache-meta"
        embedded:
          mode: embedded
          environment: lan         # "local" (default), "lan", or "wan"
          bindAddr: "10.0.0.1"     # Reachable address for cluster peers (use 127.0.0.1 for single-host local)
          bindPort: 3320
          memberlistBindAddr: "10.0.0.1"
          memberlistBindPort: 3322
          peers:
            - "10.0.0.2:3322"
          replicaCount: 2
          partitionCount: 271
          logLevel: "WARN"
          startTimeout: 10s
          shutdownTimeout: 5s
          configFile: ""           # Optional path to a native Olric YAML config file
          dmap: "rays-cache"
```

### Customization Hooks
Implement any of these interfaces as a Rays Beam to customize client options, embedded node configuration, or TLS per instance:
- `olric.OlricConfigOverride`: `OlricConfigOverride(instance string, options *olricconfig.Client)`
- `olric.OlricEmbeddedConfigOverride`: `OlricEmbeddedConfigOverride(instance string, cfg *olricconfig.Config)` (ideal for custom Memberlist discovery plugins, DMap eviction/memory limits, or custom hashers)
- `olric.OlricTLSConfigProvider`: `OlricTLSConfig(instance string) *tls.Config`

### Operational Notes
- **Key Safety**: Olric's `ramblock` engine stores key length in a single byte (`uint8`, max 255 bytes). Empty keys, keys longer than 255 bytes, and keys starting with `"ol:sha256:"` are deterministically hashed (`ol:sha256:<hex>`) consistently across all operations.
- **Expiration & Backfill Clamping**: Positive sub-millisecond TTLs are normalized up to `1ms` for `PX`. `Get` and `GetMany` convert Olric's Unix-millisecond expiry timestamps into remaining TTLs for accurate L1 backfill clamping; entries whose expiry has already elapsed are treated as misses. To preserve the `L2Store` zero-TTL (`Set(..., 0)` = no expiration) contract, the data `dmap` must keep both Olric default expiration settings (`ttlDuration` and `maxIdleDuration`) unset / `0` (in embedded mode, a non-zero effective `TTLDuration` or `MaxIdleDuration` on the data DMap is rejected with `CacheConfigurationError`; in client mode, configure the external cluster's data DMap with both `ttlDuration` and `maxIdleDuration` unset / `0`).
- **Generation Isolation**: Namespace generation counters must never expire or be evicted — otherwise `GetGeneration` returns `0` after metadata loss and can re-expose surviving generation-`0` entries after `Clear()`. Configure `metaDmap` with expiration (`ttlDuration`, `maxIdleDuration`) and eviction (`maxKeys`, `maxInuse`, `evictionPolicy: NONE`) disabled. Note that in Olric, a separate `metaDmap` inherits global `dmaps` expiration/eviction settings unless explicitly overridden under `dmaps.custom.<metaDmap>` (in embedded mode, violating metadata DMap configurations are rejected with `CacheConfigurationError`; in client mode, add a per-DMap override in the external Olric cluster whenever global `dmaps` settings enable expiration or eviction).
- **Native Pub/Sub Invalidation**: `Store` implements `NativePubSubProvider` (`PubSub() messaging.PubSub`) using Olric's cluster-wide `PUBLISH`/`SUBSCRIBE`. Under default `invalidation.mode: AUTO`, caches backed by Olric automatically propagate L1 invalidations across all peers without requiring an external message broker.

---

## Implementing a Custom `L2Store`

To integrate any other remote store (e.g., Hazelcast, DynamoDB, SQL, custom RPC), implement `L2Store` and register a qualified `L2StoreEngine` provider on a Rays `Configuration` Beam (matching the built-in drivers):

```go
type myL2Engine struct{}

func (e *myL2Engine) Store(instance string) (L2Store, Error) {
    return NewMyL2Store(instance), nil
}

type MyL2AutoConfig struct {
    Configuration
}

var _, _ = any(&MyL2AutoConfig{}).(Stereotype)

func (a *MyL2AutoConfig) MyBackend(_ struct {
    Qualifier `Name:"mybackend"`
}) L2StoreEngine {
    return &myL2Engine{}
}
```

Or pass a store directly when constructing a cache:

```go
c, err := cache.GetCache[string, *User](mgr, "users", WithL2Store[string, *User](myStore))
```
