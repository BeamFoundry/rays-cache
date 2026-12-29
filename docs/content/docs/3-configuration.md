---
title: "Configuration Reference"
weight: 3
---

# Configuration Reference

Rays Cache auto-loads its defaults from `rays.cache` and merges your application's `application.yaml` (and profile overrides) on top.

## Full YAML Reference

```yaml
rays:
  cache:
    enabled: true              # Set false to disable CacheManager auto-configuration
    instanceId: ""             # Unique node ID for InvalidationBus self-echo suppression (auto-UUID if empty)
    keyPrefix: "rays:cache"    # Global L2 key namespace prefix
    defaults:
      policy: SIEVE            # Any of the 17 built-in policies (hyphens allowed, e.g. S3-FIFO, 2Q)
      customPolicy: ""         # Name registered via eviction.RegisterCustomPolicy (overrides policy)
      maxEntries: 10000        # Max entries across all L1 shards (0 = unlimited)
      maxCost: 0               # Max aggregate cost weight across all shards (0 = unlimited)
      shards: 1                # Number of L1 shards (>= 1; higher reduces lock contention)
      ttl: 5m                  # Default L1 time-to-live (0s = no TTL expiration)
      tti: 0s                  # Sliding idle expiration (0s = disabled; capped by TTL when both > 0)
      ttlJitter: 0.0           # Random TTL jitter in [0.0, 1.0] to prevent synchronized expiry spikes
      janitorInterval: 1m      # Background expired-entry cleanup interval (0s = lazy expiry only)
      cloneMode: NONE          # NONE | AUTO | DEEP_COPY | CODEC
      codec: JSON              # JSON | GOB | MSGPACK | CBOR
      compression: NONE        # NONE | GZIP
      writeMode: WRITE_THROUGH # WRITE_THROUGH | WRITE_AROUND | WRITE_BEHIND
      failMode: FAIL_OPEN      # FAIL_OPEN | FAIL_CLOSED
      negativeCache:
        enabled: false         # Cache OptionalEmpty[V]() misses from GetOrLoad
        ttl: 30s               # Negative tombstone TTL
      l2:
        provider: ""           # "<driver>" or "<driver>:<instance>", e.g. "redis:primary"
        ttl: 15m               # Default L2 TTL (0s falls back to L1 ttl; set both to 0s for no expiration)
        genRefreshTtl: 2s      # On-demand staleness window before re-checking the L2 generation counter
      writeBehind:
        bufferSize: 1024       # Max queued entries before dropping / backpressure (>= 1)
        batchSize: 64          # Max entries flushed per L2 SetMany batch (>= 1)
        flushInterval: 100ms   # Periodic flush interval (> 0)
      invalidation:
        mode: AUTO             # AUTO | NATIVE | MESSAGING | NONE
        broker: "default"      # Rays MessagingProvider broker name (used in MESSAGING / AUTO fallback)
        topic: ""              # Topic/channel override (default: "<keyPrefix>:invalidation")
        propagateWrites: true
        propagateDeletes: true
        propagateClears: true
        propagateEvictions: false
        propagateExpirations: false
    caches:
      sessions:
        policy: LRU
        maxEntries: 0          # Explicit zero overrides defaults.maxEntries!
        ttl: 30m
        tti: 10m
        l2:
          provider: "redis:primary"
          ttl: 1h
```

## Per-Cache Override Semantics

Each entry under `rays.cache.caches.<name>` inherits all unspecified properties from `rays.cache.defaults`.
Absent fields inherit the default, while explicitly supplied zero/false/empty values (`maxEntries: 0`, `ttl: 0s`, `negativeCache.enabled: false`, `l2.provider: ""`) explicitly override the default.

Invalid enum values (for `policy`, `cloneMode`, `codec`, `compression`, `writeMode`, `failMode`, `invalidation.mode`) or invalid constraints (such as `shards: 0` or `ttlJitter: 1.5`) fail fast during container startup with a `CacheConfigurationError`.

## Key Behavioral Options

### Write Modes (`writeMode`)

| Mode | Behavior |
| :--- | :--- |
| `WRITE_THROUGH` *(default)* | Writes synchronously to L1 and L2 before returning. |
| `WRITE_AROUND` | Writes synchronously to L2 and evicts the key from L1 so the next read backfills from L2. |
| `WRITE_BEHIND` | Writes immediately to L1 and enqueues L2 writes in a background worker that batches them by remaining TTL into `SetMany` calls. Local `Delete` and `Clear` coordinate with in-flight batches so deleted keys are not restored by a drained write. |

### Failure Modes (`failMode`)

| Mode | Behavior |
| :--- | :--- |
| `FAIL_OPEN` *(default)* | L2 errors are logged, counted (`L2Errors`), and emitted via `OnL2Error`, while cache operations degrade gracefully to L1 / loader. |
| `FAIL_CLOSED` | L2 errors are returned immediately to the caller as `CacheL2Error`. |

### Value Cloning (`cloneMode`)

Because Go pointers, slices, and maps stored in L1 share memory with callers, `cloneMode` protects cached values from accidental mutation:

| Mode | Behavior |
| :--- | :--- |
| `NONE` *(default)* | Zero-copy. Fastest; callers must treat returned values as read-only. |
| `AUTO` | Automatically skips cloning for immutable types (scalars, strings, `time.Time`, structs containing only immutable fields) and deep-copies mutable references (pointers, slices, maps) while preserving cyclic object graphs and named pointer types. |
| `DEEP_COPY` | Always deep-copies via reflection (or a custom `Copier[V]` supplied with `WithCopier`). |
| `CODEC` | Clones by marshaling and unmarshaling through the configured `Codec`. |

### Serialization & Compression (`codec`, `compression`)

- **Codecs**: `JSON` (default), `GOB`, `MSGPACK` (`vmihailenco/msgpack/v5`), `CBOR` (`fxamacker/cbor/v2`).
- **Compression**: `NONE` (default) or `GZIP` (transparently wraps any codec for L2 storage).
- Supply a custom `Codec` per cache via `WithCodec`.

### TTL, TTI, and Jitter

- **TTL (`ttl`)**: Absolute lifetime from write time.
- **TTI (`tti`)**: Sliding idle timeout refreshed on every L1 hit. When both `TTL > 0` and `TTI > 0`, the refreshed idle deadline is strictly capped at the absolute TTL deadline so entries cannot live forever under continuous reads.
- **TTL Jitter (`ttlJitter`)**: Randomizes effective TTL both up and down by `±ttlJitter * ttl` (range `[0, 1]`, e.g., `0.5` yields ~`0.5x`–`1.5x` of the configured TTL) to avoid synchronized expiration storms. When backfilling from L2, the final L1 expiry is clamped to the remaining L2 TTL whenever the backend reports one (Redis, Valkey, and Olric report remaining TTL; Memcached does not, so values backfilled from Memcached use the configured L1 TTL and can outlive L2).
- **Per-Operation Overrides**: `WithTTL(d)`, `WithTTI(d)`, `WithCost(n)`, `WithSkipL1()`, and `WithSkipL2()` can be passed to `Set`, `SetMany`, and `GetOrLoad`.

### Sharding & Cost Bounds

- **`shards`**: Partitions the L1 map and lock across `N` independent shards. Aggregate shard entry and cost budgets never exceed `maxEntries` / `maxCost`.
- **`maxCost` + `Weigher`**: Pair `maxCost > 0` with `WithWeigher(WeigherFunc[K, V](...))` (or per-entry `WithCost`) to bound resident L1 memory consumption by byte size or custom weight. Note that `maxCost` tracks **resident** entries only: policies that maintain ghost history (`CLOCK_PRO`, `TWO_Q`, `ARC`, `CAR`, `S3_FIFO`) retain evicted keys in entry-count-bounded ghost lists (without byte accounting or TTL expiration), which should be considered when keys are large strings or reference large objects.
