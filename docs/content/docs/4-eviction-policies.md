---
title: "Eviction Policies"
weight: 4
---

# Eviction Policies

Rays Cache ships with **17 built-in L1 eviction policies** in `github.com/BeamFoundry/rays-cache/pkg/eviction` — ranging from classic textbook algorithms to modern scan-resistant and frequency-filtered designs — plus a registry for custom policies.

## Built-in Policies Comparison

| Policy | Enum Constant | YAML Name(s) | Hit Cost | Best Suited For |
| :--- | :--- | :--- | :--- | :--- |
| **SIEVE** *(default)* | `EvictionPolicies.SIEVE` | `SIEVE` | O(1), no list move | General-purpose web/DB workloads; great hit ratio with minimal contention (NSDI'24) |
| **S3-FIFO** | `EvictionPolicies.S3_FIFO` | `S3_FIFO`, `S3-FIFO` | O(1), 2-bit counter | One-hit-wonder & scan-heavy workloads; zero list reordering on hit (SOSP'23) |
| **W-TinyLFU** | `EvictionPolicies.W_TINYLFU` | `W_TINYLFU`, `W-TINYLFU` | Amortized O(1) + 4-row sketch | Skewed Zipfian workloads needing frequency admission filtering + recency window (periodic aging scans all 4 sketch rows) |
| **LRU** | `EvictionPolicies.LRU` | `LRU` | O(1) list move | Classic temporal-locality workloads |
| **MRU** | `EvictionPolicies.MRU` | `MRU` | O(1) list move | Cyclic scans larger than cache capacity |
| **TLRU** | `EvictionPolicies.TLRU` | `TLRU` | O(1) (O(log N) with TTI) | Evicting already-expired entries first, falling back to LRU when none have expired yet (hits call `heap.Fix` when TTI is enabled) |
| **FIFO** | `EvictionPolicies.FIFO` | `FIFO` | O(1) no-op | Ultra-simple queue semantics; zero hit overhead |
| **LIFO** | `EvictionPolicies.LIFO` | `LIFO` | O(1) no-op | Stack-like temporary buffers |
| **Random** | `EvictionPolicies.RANDOM` | `RANDOM` | O(1) no-op | Uniform random access patterns where metadata overhead provides no gain |
| **CLOCK** | `EvictionPolicies.CLOCK` | `CLOCK` | O(1) bit flip | Low-overhead LRU approximation (Second-Chance) |
| **CLOCK-Pro** | `EvictionPolicies.CLOCK_PRO` | `CLOCK_PRO`, `CLOCK-PRO` | O(1) bit flip | Scan-resistant adaptive hot/cold workloads without lock-heavy list moves |
| **LFU** | `EvictionPolicies.LFU` | `LFU` | O(1) bucket move | Stable long-term popularity distributions (LRU tie-breaking) |
| **LFUDA** | `EvictionPolicies.LFUDA` | `LFUDA` | O(log N) heap | Frequency-driven workloads where hot sets shift over time (dynamic aging) |
| **SLRU** | `EvictionPolicies.SLRU` | `SLRU` | O(1) list move | Separating one-hit probationary items from an 80% protected hot segment |
| **2Q** | `EvictionPolicies.TWO_Q` | `TWO_Q`, `2Q` | O(1) | Scan-resistant workloads using FIFO `A1in`, ghost `A1out`, and LRU `Am` |
| **ARC** | `EvictionPolicies.ARC` | `ARC` | O(1) | Workloads shifting dynamically between recency-heavy and frequency-heavy phases |
| **CAR** | `EvictionPolicies.CAR` | `CAR` | O(1) bit flip | Adaptive ARC behavior with lower hit overhead via Clock rings |

## Selecting a Policy

### Via YAML

```yaml
rays:
  cache:
    defaults:
      policy: SIEVE
    caches:
      hotCatalog:
        policy: W-TINYLFU
        maxEntries: 50000
      scanHeavy:
        policy: S3-FIFO
        maxEntries: 20000
      adaptive:
        policy: ARC
        maxEntries: 10000
```

YAML policy names are case-insensitive and normalize hyphens to underscores (`S3-FIFO` -> `S3_FIFO`, `W-TINYLFU` -> `W_TINYLFU`, `CLOCK-PRO` -> `CLOCK_PRO`, `2Q` -> `TWO_Q`).

### Programmatically

```go
cfg := DefaultCacheConfig()
cfg.Policy = EvictionPolicies.S3_FIFO
c, err := cache.NewCache[string, []byte]("assets", WithConfig[string, []byte](cfg))
```

## Implementing & Registering a Custom Policy

Implement `EvictionPolicy[K comparable]`:

```go
type EvictionPolicy[K comparable] interface {
    Name() string
    OnAdd(key K, cost int64, expiry time.Time)
    OnAccess(key K)
    OnUpdate(key K, cost int64, expiry time.Time)
    OnRemove(key K)
    Evict() (K, bool)
    Len() int
    Clear()
}
```

### Option 1: Direct Injection per Cache

```go
c, err := cache.NewCache[string, *Item](
    "items",
    WithEvictionPolicy[string, *Item](myCustomPolicy),
)
```

### Option 2: Global Registry + YAML (`customPolicy`)

Register a factory once at startup and reference it by name in YAML:

```go
_ = eviction.RegisterCustomPolicy("MY_POLICY", func(capacity int, clock Clock) any {
    return NewMyCustomPolicy[string](capacity, clock)
})
```

```yaml
rays:
  cache:
    caches:
      items:
        customPolicy: MY_POLICY
```

> Note: Passing a stateful `WithEvictionPolicy` instance forces `shards` to `1` even if a higher shard count is configured, because a single policy instance cannot be shared safely across independent shards. Register a factory via `eviction.RegisterCustomPolicy` and select it with `customPolicy` when you need multiple shards with independent policy instances.
