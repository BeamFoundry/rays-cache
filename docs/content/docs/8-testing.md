---
title: "Testing Utilities"
weight: 8
---

# Testing Utilities

`github.com/BeamFoundry/rays-cache/pkg/testing` provides deterministic, zero-sleep test doubles for unit testing caches, repositories, L2 failure modes, and cross-instance invalidation.

## Available Test Doubles

| Type | Implements | Purpose |
| :--- | :--- | :--- |
| `FakeClock` | `Clock` | Deterministic time control (`Advance(d)`, `Set(t)`) for testing TTL, TTI, jitter, and janitor sweeps |
| `FakeL2Store` | `L2Store` | In-memory L2 store with deterministic TTL expiration, call counters, and error injection (`SetGetError`, `SetSetError`, `SetDeleteError`, `SetGenError`, `SetCloseError`, `SetReportTTL`) |
| `RecordingInvalidationBus` | `InvalidationBus` | Records all published `InvalidationEvent`s and optionally fans them out synchronously to all subscribed peer managers (`NewRecordingInvalidationBus(fanout bool)`) |
| `RecordingEventListener` | `CacheEventListener` | Records every `CacheEvent` (`Hits`, `Misses`, `Sets`, `Evicts`, `Deletes`, `Clears`, `L2Errors`) for assertions |

## Example: Deterministic TTL & L2 Failover Test

```go
package myapp_test

import (
    "context"
    "time"

    . "github.com/onsi/ginkgo/v2"
    . "github.com/onsi/gomega"

    "github.com/BeamFoundry/rays-cache/pkg/cache"
    . "github.com/BeamFoundry/rays-cache/pkg/core"
    cachetesting "github.com/BeamFoundry/rays-cache/pkg/testing"
)

var _ = Describe("User Cache", func() {
    It("expires L1 entries deterministically and falls back to L2", func() {
        clk := cachetesting.NewFakeClock(time.Time{})
        l2 := cachetesting.NewFakeL2Store("fake:primary", clk)
        listener := &cachetesting.RecordingEventListener{}

        cfg := DefaultCacheConfig()
        cfg.TTL = 1 * time.Minute
        cfg.L2.TTL = 5 * time.Minute
        cfg.JanitorInterval = 0 // disable background goroutine in unit tests

        c, err := cache.NewCache[string, string](
            "users",
            WithConfig[string, string](cfg),
            WithClock[string, string](clk),
            WithL2Store[string, string](l2),
            WithEventListeners[string, string](listener),
        )
        Expect(err).NotTo(HaveOccurred())
        defer c.Close()

        ctx := context.Background()
        Expect(c.Set(ctx, "u1", "Alice")).NotTo(HaveOccurred())

        // Advance past L1 TTL (1m) but within L2 TTL (5m)
        clk.Advance(2 * time.Minute)

        opt, err := c.Get(ctx, "u1")
        Expect(err).NotTo(HaveOccurred())
        val, ok := opt.Get()
        Expect(ok).To(BeTrue())
        Expect(val).To(Equal("Alice"))
        Expect(c.Stats().L2Hits).To(Equal(int64(1)))

        // Simulate an L2 outage under FAIL_OPEN
        l2.SetGetError(NewCacheError(CacheL2ErrorName, "connection refused"))
        clk.Advance(2 * time.Minute)
        opt, err = c.Get(ctx, "missing")
        Expect(err).NotTo(HaveOccurred())
        Expect(opt.IsPresent()).To(BeFalse())
        Expect(listener.L2Errors).To(HaveLen(1))
    })
})
```

## Example: Cross-Instance Invalidation Test

```go
bus := cachetesting.NewRecordingInvalidationBus(true) // fan-out enabled
clk := cachetesting.NewFakeClock(time.Time{})

mgrA := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "node-a"}, nil, nil, OptionalOf[InvalidationBus](bus), clk, nil)
mgrB := cache.NewCacheManager(&cache.ManagerConfig{InstanceID: "node-b"}, nil, nil, OptionalOf[InvalidationBus](bus), clk, nil)
Expect(mgrA.SubscribeInvalidation()).NotTo(HaveOccurred())
Expect(mgrB.SubscribeInvalidation()).NotTo(HaveOccurred())

cacheA, _ := cache.GetCache[string, string](mgrA, "users")
cacheB, _ := cache.GetCache[string, string](mgrB, "users")

_ = cacheB.Set(ctx, "u1", "stale")
_ = cacheA.Delete(ctx, "u1") // broadcasts DELETE -> evicts "u1" from cacheB's L1!

opt, _ := cacheB.Get(ctx, "u1")
Expect(opt.IsPresent()).To(BeFalse())
```

## Testing Inside the Rays Container

With `github.com/BeamFoundry/rays/pkg/testing`:

```go
GetContainer().EnableScanning()
Expect(GetContainer().LoadConfigAt(map[string]any{
    "defaults": map[string]any{"policy": "S3-FIFO", "janitorInterval": "0s"},
}, "rays.cache")).NotTo(HaveOccurred())
Expect(GetContainer().Initialize()).NotTo(HaveOccurred())

mgr := GetBeamDefaultInstance[CacheManager]()
```

## Running Optional L2 Driver Integration Tests

The Redis, Valkey, Memcached, and Olric driver modules include `-tags=integration` specs. Redis, Valkey, and Memcached skip cleanly when no server address environment variable is set; Olric spins up an ephemeral in-process Olric node automatically when `OLRIC_ADDR` is unset (testing embedded mode, cluster-client mode, and native Pub/Sub without Docker), or targets an external server when `OLRIC_ADDR` is provided:

```bash
# Run against local services from each driver's module directory (or skip when env vars are unset):
(cd pkg/l2/drivers/redis    && REDIS_ADDR=127.0.0.1:6379      GOWORK=off go test -race -tags=integration ./...)
(cd pkg/l2/drivers/valkey   && VALKEY_ADDR=127.0.0.1:6379     GOWORK=off go test -race -tags=integration ./...)
(cd pkg/l2/drivers/memcache && MEMCACHE_ADDR=127.0.0.1:11211  GOWORK=off go test -race -tags=integration ./...)
(cd pkg/l2/drivers/olric    &&                                GOWORK=off go test -race -tags=integration ./...)
```
