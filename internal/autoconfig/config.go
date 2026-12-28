package autoconfig

import (
	"strings"
	"time"

	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

type negativeCacheYAML struct {
	ttl     *time.Duration
	enabled *bool
}

type l2CacheYAML struct {
	provider      *string
	ttl           *time.Duration
	genRefreshTtl *time.Duration
}

type writeBehindYAML struct {
	flushInterval *time.Duration
	bufferSize    *int
	batchSize     *int
}

type invalidationYAML struct {
	mode                 *string
	broker               *string
	topic                *string
	propagateWrites      *bool
	propagateDeletes     *bool
	propagateClears      *bool
	propagateEvictions   *bool
	propagateExpirations *bool
}

type cacheConfigYAML struct {
	customPolicy    *string
	policy          *string
	writeMode       *string
	failMode        *string
	cloneMode       *string
	codec           *string
	compression     *string
	ttl             *time.Duration
	tti             *time.Duration
	ttlJitter       *float64
	janitorInterval *time.Duration
	maxCost         *int64
	maxEntries      *int
	shards          *int
	l2              *l2CacheYAML
	writeBehind     *writeBehindYAML
	negativeCache   *negativeCacheYAML
	invalidation    *invalidationYAML
}

func (y *cacheConfigYAML) toCacheConfig(base *CacheConfig) (CacheConfig, Error) {
	cfg := *base
	if err := y.applyEnums(&cfg); err != nil {
		return CacheConfig{}, err
	}
	y.applyScalars(&cfg)
	y.applySubConfigs(&cfg)
	return cfg, nil
}

func normalizePolicyName(raw string) string {
	norm := strings.ReplaceAll(strings.ToUpper(strings.TrimSpace(raw)), "-", "_")
	if norm == "2Q" {
		return "TWO_Q"
	}
	return norm
}

func (y *cacheConfigYAML) applyEnums(cfg *CacheConfig) Error {
	if y.policy != nil {
		var v EvictionPolicyType
		if err := v.From(normalizePolicyName(*y.policy)); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "policy", "value", *y.policy)
		}
		cfg.Policy = v
	}
	if y.cloneMode != nil {
		var v CloneMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.cloneMode))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "cloneMode", "value", *y.cloneMode)
		}
		cfg.CloneMode = v
	}
	if y.codec != nil {
		var v CodecType
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.codec))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "codec", "value", *y.codec)
		}
		cfg.Codec = v
	}
	if y.compression != nil {
		var v CompressionType
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.compression))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "compression", "value", *y.compression)
		}
		cfg.Compression = v
	}
	if y.writeMode != nil {
		var v WriteMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.writeMode))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "writeMode", "value", *y.writeMode)
		}
		cfg.WriteMode = v
	}
	if y.failMode != nil {
		var v FailMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.failMode))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "failMode", "value", *y.failMode)
		}
		cfg.FailMode = v
	}
	if y.invalidation != nil && y.invalidation.mode != nil {
		var v InvalidationMode
		if err := v.From(strings.ToUpper(strings.TrimSpace(*y.invalidation.mode))); err != nil {
			return NewCacheWrappedError(CacheConfigErrorName, err, "field", "invalidation.mode", "value", *y.invalidation.mode)
		}
		cfg.Invalidation.Mode = v
	}
	return nil
}

func (y *cacheConfigYAML) applyScalars(cfg *CacheConfig) {
	if y.customPolicy != nil {
		cfg.CustomPolicy = *y.customPolicy
	}
	if y.maxEntries != nil {
		cfg.MaxEntries = *y.maxEntries
	}
	if y.maxCost != nil {
		cfg.MaxCost = *y.maxCost
	}
	if y.shards != nil {
		cfg.Shards = *y.shards
	}
	if y.ttl != nil {
		cfg.TTL = *y.ttl
	}
	if y.tti != nil {
		cfg.TTI = *y.tti
	}
	if y.ttlJitter != nil {
		cfg.TTLJitter = *y.ttlJitter
	}
	if y.janitorInterval != nil {
		cfg.JanitorInterval = *y.janitorInterval
	}
}

func (y *cacheConfigYAML) applySubConfigs(cfg *CacheConfig) {
	if y.negativeCache != nil {
		if y.negativeCache.enabled != nil {
			cfg.NegativeCache.Enabled = *y.negativeCache.enabled
		}
		if y.negativeCache.ttl != nil {
			cfg.NegativeCache.TTL = *y.negativeCache.ttl
		}
	}
	if y.l2 != nil {
		if y.l2.provider != nil {
			cfg.L2.Provider = *y.l2.provider
		}
		if y.l2.ttl != nil {
			cfg.L2.TTL = *y.l2.ttl
		}
		if y.l2.genRefreshTtl != nil {
			cfg.L2.GenRefreshTTL = *y.l2.genRefreshTtl
		}
	}
	if y.writeBehind != nil {
		if y.writeBehind.bufferSize != nil {
			cfg.WriteBehind.BufferSize = *y.writeBehind.bufferSize
		}
		if y.writeBehind.batchSize != nil {
			cfg.WriteBehind.BatchSize = *y.writeBehind.batchSize
		}
		if y.writeBehind.flushInterval != nil {
			cfg.WriteBehind.FlushInterval = *y.writeBehind.flushInterval
		}
	}
	if y.invalidation != nil {
		if y.invalidation.broker != nil {
			cfg.Invalidation.Broker = *y.invalidation.broker
		}
		if y.invalidation.topic != nil {
			cfg.Invalidation.Topic = *y.invalidation.topic
		}
		if y.invalidation.propagateWrites != nil {
			cfg.Invalidation.PropagateWrites = *y.invalidation.propagateWrites
		}
		if y.invalidation.propagateDeletes != nil {
			cfg.Invalidation.PropagateDeletes = *y.invalidation.propagateDeletes
		}
		if y.invalidation.propagateClears != nil {
			cfg.Invalidation.PropagateClears = *y.invalidation.propagateClears
		}
		if y.invalidation.propagateEvictions != nil {
			cfg.Invalidation.PropagateEvictions = *y.invalidation.propagateEvictions
		}
		if y.invalidation.propagateExpirations != nil {
			cfg.Invalidation.PropagateExpirations = *y.invalidation.propagateExpirations
		}
	}
}

// CacheConfigurationProperties binds the `rays.cache` YAML configuration subtree.
type CacheConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache"`
	defaults                cacheConfigYAML
	caches                  map[string]cacheConfigYAML
	instanceId              string
	keyPrefix               string
}

var _, _ = any(&CacheConfigurationProperties{}).(Stereotype)

// ToManagerConfig converts the bound YAML properties into a [cache.ManagerConfig].
func (p *CacheConfigurationProperties) ToManagerConfig() (*cache.ManagerConfig, Error) {
	def := DefaultCacheConfig()
	baseDefaults, err := p.defaults.toCacheConfig(&def)
	if err != nil {
		return nil, err
	}
	if valErr := baseDefaults.Validate(); valErr != nil {
		return nil, valErr
	}
	named := make(map[string]CacheConfig, len(p.caches))
	for name := range p.caches {
		override := p.caches[name]
		resolved, convErr := override.toCacheConfig(&baseDefaults)
		if convErr != nil {
			return nil, convErr
		}
		if valErr := resolved.Validate(); valErr != nil {
			return nil, valErr
		}
		named[name] = resolved
	}
	return &cache.ManagerConfig{
		InstanceID:   p.instanceId,
		KeyPrefix:    p.keyPrefix,
		Defaults:     baseDefaults,
		NamedConfigs: named,
	}, nil
}
