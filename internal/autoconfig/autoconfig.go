package autoconfig

import (
	"embed"

	"github.com/BeamFoundry/rays"
	"github.com/BeamFoundry/rays-cache/pkg/cache"
	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
	"github.com/BeamFoundry/rays/pkg/messaging"
)

//go:embed config/*.yaml
var configFS embed.FS

func init() {
	//nolint:errcheck // Default embedded config FS registration during module init
	_ = rays.ApplicationContext().AddDefaultConfigFS(configFS)
}

// CacheAutoConfiguration wires the default [CacheManager] into the Rays IoC container.
type CacheAutoConfiguration struct {
	Configuration
	ConditionalOnProperty `Name:"rays.cache.enabled" MatchIfMissing:"true"`

	props             *CacheConfigurationProperties         `@:"Inject"`
	l2Engines         map[string]L2StoreEngine              `@:"Inject"`
	logger            Logging                               `@:"Inject"`
	bus               Optional[InvalidationBus]             `@:"Inject"`
	messagingProvider Optional[messaging.MessagingProvider] `@:"Inject"`
	clock             Optional[Clock]                       `@:"Inject"`
	listeners         []CacheEventListener                  `@:"Inject"`
}

var _, _ = any(&CacheAutoConfiguration{}).(Stereotype)

// CacheManager provides the default [CacheManager] Beam when no custom [CacheManager] is registered.
func (a *CacheAutoConfiguration) CacheManager(
	_ struct {
		ConditionalOnMissingBeam
		Primary
	},
) (CacheManager, Error) {
	var clk Clock
	if c, ok := a.clock.Get(); ok {
		clk = c
	}
	mgrCfg, err := a.props.ToManagerConfig()
	if err != nil {
		return nil, err
	}
	var mgrOpts []cache.ManagerOption
	if mp, ok := a.messagingProvider.Get(); ok {
		mgrOpts = append(mgrOpts, cache.WithMessagingProvider(mp))
	}
	mgr := cache.NewCacheManager(
		mgrCfg,
		a.l2Engines,
		a.listeners,
		a.bus,
		clk,
		a.logger,
		mgrOpts...,
	)
	if err := mgr.SubscribeInvalidation(); err != nil {
		return nil, err
	}
	return mgr, nil
}

// CacheLifecycleHook ensures the active [CacheManager] flushes write-behind buffers,
// stops L1 janitors, and closes L2 connections during Rays container teardown.
type CacheLifecycleHook struct {
	Component
	ConditionalOnProperty `Name:"rays.cache.enabled" MatchIfMissing:"true"`

	manager Optional[CacheManager] `@:"Inject"`
}

var _, _ = any(&CacheLifecycleHook{}).(Stereotype)

// PreDestroy closes the active [CacheManager] if registered.
func (h *CacheLifecycleHook) PreDestroy() Error {
	if mgr, ok := h.manager.Get(); ok {
		return mgr.Close()
	}
	return nil
}
