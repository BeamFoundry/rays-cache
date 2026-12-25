package eviction

import (
	"strings"
	"sync"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

// Factory creates a new [EvictionPolicy] instance for any comparable key type.
// Register custom policies via [RegisterCustomPolicy] or pass them directly with [WithEvictionPolicy].
type CustomFactory func(capacity int, clock Clock) any

var (
	customMu       sync.RWMutex
	customPolicies = map[string]CustomFactory{}
)

// RegisterCustomPolicy registers a custom policy factory under name (case-insensitive).
// The factory must return an [EvictionPolicy[K]] compatible with the requested key type K.
func RegisterCustomPolicy(name string, factory CustomFactory) Error {
	norm := strings.ToUpper(strings.TrimSpace(name))
	if norm == "" {
		return NewCacheError(CacheConfigErrorName, "custom eviction policy name cannot be empty")
	}
	if factory == nil {
		return NewCacheError(CacheConfigErrorName, "custom eviction policy factory cannot be nil", "policy", norm)
	}
	customMu.Lock()
	customPolicies[norm] = factory
	customMu.Unlock()
	return nil
}

// UnregisterCustomPolicy removes a previously registered custom policy factory.
func UnregisterCustomPolicy(name string) {
	norm := strings.ToUpper(strings.TrimSpace(name))
	customMu.Lock()
	delete(customPolicies, norm)
	customMu.Unlock()
}

// New constructs a built-in [EvictionPolicy] for policyType (or a registered custom policy when customName is non-empty).
func New[K comparable](policyType EvictionPolicyType, customName string, capacity int, clock Clock) (EvictionPolicy[K], Error) {
	if clock == nil {
		clock = SystemClock{}
	}
	if norm := strings.ToUpper(strings.TrimSpace(customName)); norm != "" {
		customMu.RLock()
		factory, ok := customPolicies[norm]
		customMu.RUnlock()
		if !ok {
			return nil, NewCacheError(CacheConfigErrorName, "unknown custom eviction policy", "policy", norm)
		}
		raw := factory(capacity, clock)
		typed, valid := raw.(EvictionPolicy[K])
		if !valid {
			return nil, NewCacheError(CacheConfigErrorName, "custom eviction policy does not implement EvictionPolicy[K]", "policy", norm)
		}
		return typed, nil
	}

	switch policyType {
	case EvictionPolicies.FIFO:
		return NewFIFO[K](capacity), nil
	case EvictionPolicies.LIFO:
		return NewLIFO[K](capacity), nil
	case EvictionPolicies.RANDOM:
		return NewRandom[K](capacity), nil
	case EvictionPolicies.LRU:
		return NewLRU[K](capacity), nil
	case EvictionPolicies.MRU:
		return NewMRU[K](capacity), nil
	case EvictionPolicies.TLRU:
		return NewTLRU[K](capacity, clock), nil
	case EvictionPolicies.CLOCK:
		return NewClock[K](capacity), nil
	case EvictionPolicies.CLOCK_PRO:
		return NewClockPro[K](capacity), nil
	case EvictionPolicies.LFU:
		return NewLFU[K](capacity), nil
	case EvictionPolicies.LFUDA:
		return NewLFUDA[K](capacity), nil
	case EvictionPolicies.SLRU:
		return NewSLRU[K](capacity), nil
	case EvictionPolicies.TWO_Q:
		return NewTwoQ[K](capacity), nil
	case EvictionPolicies.ARC:
		return NewARC[K](capacity), nil
	case EvictionPolicies.CAR:
		return NewCAR[K](capacity), nil
	case EvictionPolicies.W_TINYLFU:
		return NewWTinyLFU[K](capacity), nil
	case EvictionPolicies.S3_FIFO:
		return NewS3FIFO[K](capacity), nil
	default:
		return NewSIEVE[K](capacity), nil
	}
}
