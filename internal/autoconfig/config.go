package autoconfig

import (
	"strings"
	"time"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
)

type negativeCacheYAML struct {
	ttl     time.Duration
	enabled bool
}

type l2CacheYAML struct {
	provider      string
	ttl           time.Duration
	genRefreshTtl time.Duration
}

type writeBehindYAML struct {
	flushInterval time.Duration
	bufferSize    int
	batchSize     int
}

type invalidationYAML struct {
	propagateWrites      bool
	propagateDeletes     bool
	propagateClears      bool
	propagateEvictions   bool
	propagateExpirations bool
}

type cacheConfigYAML struct {
	customPolicy    string
	policy          string
	writeMode       string
	failMode        string
	cloneMode       string
	codec           string
	compression     string
	l2              l2CacheYAML
	writeBehind     writeBehindYAML
	negativeCache   negativeCacheYAML
	ttl             time.Duration
	tti             time.Duration
	ttlJitter       float64
	janitorInterval time.Duration
	maxCost         int64
	maxEntries      int
	shards          int
	invalidation    invalidationYAML
}

func (y *cacheConfigYAML) toCacheConfig(base *CacheConfig) CacheConfig {
	cfg := *base
	if y.policy != "" {
		var v EvictionPolicyType
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.policy))); err == nil {
			cfg.Policy = v
		}
	}
	if y.customPolicy != "" {
		cfg.CustomPolicy = y.customPolicy
	}
	if y.maxEntries > 0 {
		cfg.MaxEntries = y.maxEntries
	}
	if y.maxCost > 0 {
		cfg.MaxCost = y.maxCost
	}
	if y.shards > 0 {
		cfg.Shards = y.shards
	}
	if y.ttl > 0 {
		cfg.TTL = y.ttl
	}
	if y.tti > 0 {
		cfg.TTI = y.tti
	}
	if y.ttlJitter > 0 {
		cfg.TTLJitter = y.ttlJitter
	}
	if y.janitorInterval > 0 {
		cfg.JanitorInterval = y.janitorInterval
	}
	if y.cloneMode != "" {
		var v CloneMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.cloneMode))); err == nil {
			cfg.CloneMode = v
		}
	}
	if y.codec != "" {
		var v CodecType
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.codec))); err == nil {
			cfg.Codec = v
		}
	}
	if y.compression != "" {
		var v CompressionType
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.compression))); err == nil {
			cfg.Compression = v
		}
	}
	if y.writeMode != "" {
		var v WriteMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.writeMode))); err == nil {
			cfg.WriteMode = v
		}
	}
	if y.failMode != "" {
		var v FailMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(y.failMode))); err == nil {
			cfg.FailMode = v
		}
	}
	if y.negativeCache.enabled {
		cfg.NegativeCache.Enabled = true
	}
	if y.negativeCache.ttl > 0 {
		cfg.NegativeCache.TTL = y.negativeCache.ttl
	}
	if y.l2.provider != "" {
		cfg.L2.Provider = y.l2.provider
	}
	if y.l2.ttl > 0 {
		cfg.L2.TTL = y.l2.ttl
	}
	if y.l2.genRefreshTtl > 0 {
		cfg.L2.GenRefreshTTL = y.l2.genRefreshTtl
	}
	if y.writeBehind.bufferSize > 0 {
		cfg.WriteBehind.BufferSize = y.writeBehind.bufferSize
	}
	if y.writeBehind.batchSize > 0 {
		cfg.WriteBehind.BatchSize = y.writeBehind.batchSize
	}
	if y.writeBehind.flushInterval > 0 {
		cfg.WriteBehind.FlushInterval = y.writeBehind.flushInterval
	}
	if y.invalidation.propagateWrites {
		cfg.Invalidation.PropagateWrites = true
	}
	if y.invalidation.propagateDeletes {
		cfg.Invalidation.PropagateDeletes = true
	}
	if y.invalidation.propagateClears {
		cfg.Invalidation.PropagateClears = true
	}
	if y.invalidation.propagateEvictions {
		cfg.Invalidation.PropagateEvictions = true
	}
	if y.invalidation.propagateExpirations {
		cfg.Invalidation.PropagateExpirations = true
	}
	return cfg
}

// CacheConfigurationProperties binds the `rays.cache` YAML configuration subtree.
type CacheConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache"`
	caches                  map[string]cacheConfigYAML
	instanceId              string
	keyPrefix               string
	defaults                cacheConfigYAML
}

var _, _ = any(&CacheConfigurationProperties{}).(Stereotype)

// ToManagerConfig converts the bound YAML properties into a [cache.ManagerConfig].
func (p *CacheConfigurationProperties) ToManagerConfig() *cache.ManagerConfig {
	def := DefaultCacheConfig()
	baseDefaults := p.defaults.toCacheConfig(&def)
	baseDefaults.Invalidation = InvalidationConfig{
		PropagateWrites:      p.defaults.invalidation.propagateWrites,
		PropagateDeletes:     p.defaults.invalidation.propagateDeletes,
		PropagateClears:      p.defaults.invalidation.propagateClears,
		PropagateEvictions:   p.defaults.invalidation.propagateEvictions,
		PropagateExpirations: p.defaults.invalidation.propagateExpirations,
	}
	named := make(map[string]CacheConfig, len(p.caches))
	for name := range p.caches {
		override := p.caches[name]
		named[name] = override.toCacheConfig(&baseDefaults)
	}
	return &cache.ManagerConfig{
		InstanceID:   p.instanceId,
		KeyPrefix:    p.keyPrefix,
		Defaults:     baseDefaults,
		NamedConfigs: named,
	}
}
