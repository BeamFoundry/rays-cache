---
title: "Observability & Invalidation"
weight: 7
---

# Observability & Invalidation

## 1. Built-in Statistics (`CacheStatsSnapshot`)

Every `Cache` and `CacheManager` exposes lock-free atomic counters via `Stats()`:

```go
snap := userCache.Stats()
fmt.Printf(
    "L1 hit ratio: %.2f%%, L2 hit ratio: %.2f%%, overall: %.2f%%, entries: %d, cost: %d\n",
    snap.L1HitRatio()*100,
    snap.L2HitRatio()*100,
    snap.OverallHitRatio()*100,
    snap.Entries,
    snap.Cost,
)

// Aggregate stats across all registered caches:
allStats := cacheManager.Stats()
```

Available counters on `CacheStatsSnapshot`:
`L1Hits`, `L1Misses`, `L2Hits`, `L2Misses`, `Loads`, `LoadErrors`, `L2Errors`, `Sets`, `Deletes`, `Clears`, `Evictions`, `Expirations`, `Entries`, `Cost`.

---

## 2. Custom Event Listeners (`CacheEventListener`)

Implement `CacheEventListener` (embedding `NoopCacheEventListener` to override only the hooks you care about) as a Rays Beam — `DefaultCacheManager` automatically discovers and attaches every `CacheEventListener` Beam in the container:

```go
type AuditCacheListener struct {
    Component
    NoopCacheEventListener
}

var _ CacheEventListener = &AuditCacheListener{}
var _, _ = any(&AuditCacheListener{}).(Stereotype)

func (l *AuditCacheListener) OnL2Error(ctx context.Context, ev *CacheEvent) {
    // Alert or log L2 backend degradation
}
```

Or attach listeners per cache programmatically with `WithEventListeners(listener)`.

---

## 3. OpenTelemetry Sub-Module (`pkg/contrib/otel`)

Install and blank-import the independent OpenTelemetry sub-module:

```bash
go get github.com/BeamFoundry/rays-cache/pkg/contrib/otel
```

```go
import _ "github.com/BeamFoundry/rays-cache/pkg/contrib/otel"
```

`OtelCacheEventListener` automatically uses any `otelmetric.MeterProvider` and `oteltrace.TracerProvider` Beams registered in the Rays container (falling back to global OpenTelemetry providers).

### Configuration (`rays.cache.otel`)

```yaml
rays:
  cache:
    otel:
      withoutMetrics: false   # Set true to disable OpenTelemetry counters
      withoutTraces: false    # Set true to disable trace span events
```

### Emitted Metrics

| Counter | Attributes |
| :--- | :--- |
| `rays.cache.hits` | `cache.name`, `cache.tier` (`L1` / `L2`) |
| `rays.cache.misses` | `cache.name`, `cache.tier` |
| `rays.cache.sets` | `cache.name`, `cache.tier` |
| `rays.cache.evictions` | `cache.name`, `cache.tier`, `cache.reason` |
| `rays.cache.deletes` | `cache.name`, `cache.tier` |
| `rays.cache.clears` | `cache.name`, `cache.tier` |
| `rays.cache.l2.errors` | `cache.name`, `cache.tier` |

### Tracing Behavior
- When `ctx` contains an active **recording** span (`span.IsRecording()`), `OtelCacheEventListener` attaches lightweight span events (`cache.hit`, `cache.miss`, `cache.set`, `cache.evict`, `cache.delete`, `cache.clear`, `cache.l2.error`) directly to the parent span.
- When no recording span is present in `ctx`, it falls back to starting and ending a short span on the configured tracer.

---

## 4. Cross-Instance L1 Invalidation (`InvalidationBus` & `rays/pkg/messaging`)

When multiple application instances each maintain a local L1 cache in front of a shared database or L2 store, an instance mutating or clearing data broadcasts an `InvalidationEvent` on a **best-effort** basis so peer instances can evict their stale L1 entries. Note that publication errors are logged without failing the cache mutation (even under `FAIL_CLOSED`), and native Redis/Valkey/Olric Pub/Sub delivery is at-most-once — peers may therefore retain stale L1 entries after a mutation until TTL/TTI expiry or a subsequent invalidation.

### Built-in Transport Resolution (`invalidation.mode`)

`rays-cache` provides a single generic `cache.MessagingInvalidationBus` built on top of `rays/pkg/messaging.PubSub` (`WithBroadcast()` + `WithSubscriberID(instanceID)`). Both native L2 Pub/Sub drivers (Redis, Valkey, Olric) and external Rays messaging brokers (`messaging.MessagingProvider`, e.g., `rays-windmill`) share this same transport layer.

| Mode | Resolution Behavior |
| :--- | :--- |
| `AUTO` *(default)* | 1. Custom `InvalidationBus` Beam if registered → 2. L2 store `NativePubSubProvider` (Redis/Valkey/Olric; skipped for `L1Only` caches) → 3. Rays `messaging.MessagingProvider` (`invalidation.broker`) → 4. Disabled gracefully if none is available |
| `NATIVE` | Requires an attached L2 store implementing `NativePubSubProvider` (Redis/Valkey/Olric); fails fast with `CacheConfigurationError` on Memcached or `L1Only` caches |
| `MESSAGING` | Requires a Rays `messaging.MessagingProvider` Beam and resolves `invalidation.broker` (default `"default"`); fails fast with `CacheConfigurationError` if absent |
| `NONE` | Disables cross-instance invalidation for the cache |

### Configuration

```yaml
rays:
  cache:
    instanceId: "pod-web-1" # Must be distinct per instance (or omit to auto-generate a unique UUID)
    defaults:
      invalidation:
        mode: AUTO          # AUTO | NATIVE | MESSAGING | NONE
        broker: "default"   # Rays MessagingProvider broker name
        topic: ""           # Default: "<keyPrefix>:invalidation"
        propagateWrites: true
        propagateDeletes: true
        propagateClears: true
        propagateEvictions: false
        propagateExpirations: false
```

- **Shared Topic & Deduplication**: By default, caches share `<keyPrefix>:invalidation` (or a custom `invalidation.topic` override). `DefaultCacheManager` deduplicates managed `MessagingInvalidationBus` instances per `(transport, topic)`, subscribes once to `ApplyRemoteInvalidation`, and cleanly closes all subscriptions before closing L2 stores during shutdown. Note that standard Redis/Valkey Pub/Sub channels are server-global (not isolated by logical `db` index), so separate trust domains sharing a broker or Redis server should use distinct `invalidation.topic` names protected by ACLs or separate broker endpoints.
- **Resilience**: Configuration errors (`NATIVE` on Memcached, `MESSAGING` without `MessagingProvider`, invalid `mode`) always fail fast. For **managed buses** resolved per cache, transient `Subscribe` failures respect the cache's `failMode` (`FAIL_OPEN` logs a warning and continues without a bus; `FAIL_CLOSED` returns the error); by contrast, if a custom `InvalidationBus` Beam fails `Subscribe` during manager startup, startup returns that error even under `FAIL_OPEN`. Malformed incoming payloads are logged and dropped so persistent brokers do not infinite-retry poison messages.
- **Self-Echo & Prefix Safety**: Incoming events with `event.InstanceID == manager.InstanceID()` are ignored to prevent echo loops, and each target `TieredCache` checks `event.KeyPrefix` before applying the invalidation:
  - `DELETE` evicts the encoded keys from L1 (and cancels queued write-behind writes for delete reasons, preserving L1-only eviction for `EVICTION`/`EXPIRED` reasons) without rebroadcasting.
  - `CLEAR` clears L1, advances the local load fence, and resets the cached L2 generation so the next L2 read fetches the new generation. When `WRITE_BEHIND` is enabled, a remote `CLEAR` also discards pending local writes and waits for in-flight batches so discarded writes do not reach L2.

### Custom `InvalidationBus` or Standalone `MessagingInvalidationBus`

You can either register a custom Rays Beam implementing `InvalidationBus` (which takes precedence in `AUTO` mode):

```go
type InvalidationBus interface {
    Publish(ctx context.Context, event *InvalidationEvent) Error
    Subscribe(handler func(context.Context, *InvalidationEvent) Error) Error
    Close() Error
}
```

Or construct `MessagingInvalidationBus` directly with any `messaging.PubSub` (for standalone usage or tests with `messaging.NewFakePubSub()`):

```go
bus, err := cache.NewMessagingInvalidationBus(
    pubsub,
    "myapp:cache:invalidation",
    cache.WithBusInstanceID("node-1"),
)
```
