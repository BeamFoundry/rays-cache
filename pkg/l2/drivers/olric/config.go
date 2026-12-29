package olric

import (
	"crypto/tls"
	"net"
	"strconv"
	"strings"
	"time"

	olriclib "github.com/olric-data/olric"
	olricconfig "github.com/olric-data/olric/config"

	. "github.com/BeamFoundry/rays-cache/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/core"
	. "github.com/BeamFoundry/rays/pkg/lang"
)

const (
	// ModeClient connects to an external Olric cluster over TCP using [olriclib.ClusterClient].
	ModeClient = "client"
	// ModeEmbedded starts an in-process Olric cluster member using [olriclib.EmbeddedClient].
	ModeEmbedded = "embedded"

	envLocal = "local"
	envLAN   = "lan"
	envWAN   = "wan"

	defaultHost            = "127.0.0.1"
	defaultPort            = olricconfig.DefaultPort
	defaultInstance        = "primary"
	driverName             = "olric"
	defaultDMap            = "rays-cache"
	defaultStartTimeout    = 10 * time.Second
	defaultShutdownTimeout = 5 * time.Second
	defaultCloseTimeout    = 5 * time.Second
)

// OlricConfigOverride can be implemented by a Beam to customize [*olricconfig.Client] per instance.
type OlricConfigOverride interface {
	OlricConfigOverride(instance string, options *olricconfig.Client)
}

// OlricEmbeddedConfigOverride can be implemented by a Beam to customize [*olricconfig.Config]
// for embedded Olric instances (for example, ServiceDiscovery plugins, DMap limits, or custom Hasher).
type OlricEmbeddedConfigOverride interface {
	OlricEmbeddedConfigOverride(instance string, cfg *olricconfig.Config)
}

// OlricTLSConfigProvider can be implemented by a Beam to provide a [*tls.Config] per instance.
type OlricTLSConfigProvider interface {
	OlricTLSConfig(instance string) *tls.Config
}

type olricInstanceConfig struct {
	mode                      string
	host                      string
	dmap                      string
	metaDmap                  string
	password                  string
	environment               string
	configFile                string
	bindAddr                  string
	memberlistBindAddr        string
	logLevel                  string
	addrs                     []string
	peers                     []string
	dialTimeout               time.Duration
	readTimeout               time.Duration
	writeTimeout              time.Duration
	routingTableFetchInterval time.Duration
	startTimeout              time.Duration
	shutdownTimeout           time.Duration
	partitionCount            uint64
	port                      int
	poolSize                  int
	minIdleConns              int
	maxRetries                int
	bindPort                  int
	memberlistBindPort        int
	replicaCount              int
}

var loadOlricConfigFile = olricconfig.Load

func (c *olricInstanceConfig) resolvedMode() (string, Error) {
	mode := strings.ToLower(strings.TrimSpace(c.mode))
	switch mode {
	case "", ModeClient:
		return ModeClient, nil
	case ModeEmbedded:
		return ModeEmbedded, nil
	default:
		return "", NewCacheError(
			CacheConfigErrorName,
			"invalid olric mode; expected client or embedded",
			"mode", c.mode,
		)
	}
}

func (c *olricInstanceConfig) resolvedDMap() string {
	if name := strings.TrimSpace(c.dmap); name != "" {
		return name
	}
	return defaultDMap
}

func (c *olricInstanceConfig) resolvedMetaDMap() string {
	if name := strings.TrimSpace(c.metaDmap); name != "" {
		return name
	}
	return c.resolvedDMap()
}

func (c *olricInstanceConfig) resolvedAddrs() []string {
	addrs := append([]string(nil), c.addrs...)
	if len(addrs) == 0 {
		host := c.host
		if host == "" {
			host = defaultHost
		}
		port := c.port
		if port <= 0 {
			port = defaultPort
		}
		addrs = []string{net.JoinHostPort(host, strconv.Itoa(port))}
	}
	return addrs
}

func (c *olricInstanceConfig) applyClientSettings(clientCfg *olricconfig.Client) {
	if c.dialTimeout != 0 {
		clientCfg.DialTimeout = c.dialTimeout
	}
	if c.readTimeout != 0 {
		clientCfg.ReadTimeout = c.readTimeout
	}
	if c.writeTimeout != 0 {
		clientCfg.WriteTimeout = c.writeTimeout
	}
	if c.poolSize != 0 {
		clientCfg.PoolSize = c.poolSize
	}
	if c.minIdleConns != 0 {
		clientCfg.MinIdleConns = c.minIdleConns
	}
	if c.maxRetries != 0 {
		clientCfg.MaxRetries = c.maxRetries
	}
	if c.password != "" {
		if clientCfg.Authentication == nil {
			clientCfg.Authentication = &olricconfig.Authentication{}
		}
		clientCfg.Authentication.Password = c.password
	}
}

func (c *olricInstanceConfig) toClientConfig() *olricconfig.Client {
	clientCfg := olricconfig.NewClient()
	c.applyClientSettings(clientCfg)
	return clientCfg
}

func (c *olricInstanceConfig) clusterClientOptions(clientCfg *olricconfig.Client) []olriclib.ClusterClientOption {
	opts := []olriclib.ClusterClientOption{olriclib.WithConfig(clientCfg)}
	if c.routingTableFetchInterval > 0 {
		opts = append(opts, olriclib.WithRoutingTableFetchInterval(c.routingTableFetchInterval))
	}
	return opts
}

func (c *olricInstanceConfig) toEmbeddedConfig() (*olricconfig.Config, Error) {
	var cfg *olricconfig.Config
	if file := strings.TrimSpace(c.configFile); file != "" {
		loaded, err := loadOlricConfigFile(file)
		if err != nil {
			return nil, NewCacheWrappedError(CacheConfigErrorName, err, "config_file", file)
		}
		cfg = loaded
	} else {
		env := strings.ToLower(strings.TrimSpace(c.environment))
		switch env {
		case "", envLocal:
			env = envLocal
		case envLAN, envWAN:
		default:
			return nil, NewCacheError(
				CacheConfigErrorName,
				"invalid olric embedded environment; expected local, lan, or wan",
				"environment", c.environment,
			)
		}
		cfg = olricconfig.New(env)
	}

	if cfg.Client == nil {
		cfg.Client = olricconfig.NewClient()
	}
	c.applyClientSettings(cfg.Client)

	if c.bindAddr != "" {
		cfg.BindAddr = c.bindAddr
	}
	if c.bindPort > 0 {
		cfg.BindPort = c.bindPort
	}
	if cfg.MemberlistConfig != nil {
		if c.memberlistBindAddr != "" {
			cfg.MemberlistConfig.BindAddr = c.memberlistBindAddr
		}
		if c.memberlistBindPort > 0 {
			cfg.MemberlistConfig.BindPort = c.memberlistBindPort
			cfg.MemberlistConfig.AdvertisePort = c.memberlistBindPort
		}
	}
	if len(c.peers) > 0 {
		cfg.Peers = append([]string(nil), c.peers...)
	}
	if c.replicaCount > 0 {
		cfg.ReplicaCount = c.replicaCount
	}
	if c.partitionCount > 0 {
		cfg.PartitionCount = c.partitionCount
	}
	if c.logLevel != "" {
		cfg.LogLevel = strings.ToUpper(strings.TrimSpace(c.logLevel))
	}
	if c.password != "" {
		if cfg.Authentication == nil {
			cfg.Authentication = &olricconfig.Authentication{}
		}
		cfg.Authentication.Password = c.password
	}
	return cfg, nil
}

// OlricConfigurationProperties binds `rays.cache.l2.olric` YAML configuration.
type OlricConfigurationProperties struct {
	ConfigurationProperties `Name:"rays.cache.l2"`
	olric                   map[string]olricInstanceConfig
}

var _, _ = any(&OlricConfigurationProperties{}).(Stereotype)

func (p *OlricConfigurationProperties) configFor(instance string) olricInstanceConfig {
	if cfg, ok := p.olric[instance]; ok {
		return cfg
	}
	if cfg, ok := p.olric[defaultInstance]; ok {
		return cfg
	}
	return olricInstanceConfig{}
}
