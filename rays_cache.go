// # Initialization
//
// This package should be blank-imported from a main file alongside rays:
//
//	package main
//
//	import (
//	  "github.com/BeamFoundry/rays"
//	  _ "github.com/BeamFoundry/rays-cache"
//	)
//
// Importing this package registers the default `rays.cache` YAML configuration,
// the default [github.com/BeamFoundry/rays-cache/pkg/core.CacheManager] auto-configuration,
// and graceful shutdown hooks for L1 janitors, write-behind buffers, and L2 backends.
//
// # Packages
//
// This project organizes its code into the following packages:
//
//   - [github.com/BeamFoundry/rays-cache/pkg/core]: Generic [Cache], [CacheManager], [EvictionPolicy], [L2Store], [Codec], [CacheEventListener], and [InvalidationBus] contracts.
//   - [github.com/BeamFoundry/rays-cache/pkg/eviction]: 17 built-in L1 eviction policies (SIEVE, FIFO, LIFO, Random, LRU, MRU, TLRU, CLOCK, CLOCK-Pro, LFU, LFUDA, SLRU, 2Q, ARC, CAR, W-TinyLFU, S3-FIFO) and custom policy registry.
//   - [github.com/BeamFoundry/rays-cache/pkg/codec]: JSON, Gob, Msgpack, CBOR codecs and optional GZIP compression.
//   - [github.com/BeamFoundry/rays-cache/pkg/cache]: Tiered L1+L2 cache, sharded L1 store, singleflight, write-behind, value cloning, [DefaultCacheManager], and [CacheRef].
//   - [github.com/BeamFoundry/rays-cache/pkg/repo]: Reflection and `@:"Cache{...}"` tag-driven repository caching and Rays transaction enlistment.
//   - [github.com/BeamFoundry/rays-cache/pkg/testing]: Deterministic fakes for unit testing caches and invalidation flows.
package rays_cache //nolint:revive // Matches BeamFoundry Rays adapter root package naming convention.

import (
	_ "github.com/BeamFoundry/rays-cache/internal/autoconfig" // Register default cache YAML config and CacheManager auto-configuration.
)
