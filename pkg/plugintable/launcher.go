// Package plugintable calls a Steampipe plugin's gRPC Execute interface directly - no
// Postgres, no FDW, no pkg/pluginmanager_service daemon. It spawns and owns plugin OS
// processes itself, so it is also responsible for replicating the throttling and memory
// protections that the plugin-manager daemon normally provides. See the "Throttling, memory,
// and concurrency" section of the design plan for the reasoning behind every RPC call here -
// skipping any of them degrades silently (hammered APIs, unbounded memory) rather than loudly.
package plugintable

import (
	"fmt"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	goplugin "github.com/hashicorp/go-plugin"
	"github.com/spf13/viper"
	"github.com/turbot/go-kit/logging"
	pconstants "github.com/turbot/pipe-fittings/v2/constants"
	pfilepaths "github.com/turbot/pipe-fittings/v2/filepaths"
	"github.com/turbot/pipe-fittings/v2/modconfig"
	ppplugin "github.com/turbot/pipe-fittings/v2/plugin"
	sdkgrpc "github.com/turbot/steampipe-plugin-sdk/v6/grpc"
	sdkproto "github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	sdkshared "github.com/turbot/steampipe-plugin-sdk/v6/grpc/shared"
	sdklogging "github.com/turbot/steampipe-plugin-sdk/v6/logging"
	"github.com/turbot/steampipe/v2/pkg/constants"
	"github.com/turbot/steampipe/v2/pkg/filepaths"
	"github.com/turbot/steampipe/v2/pkg/steampipeconfig"
)

// LauncherOptions controls throttling/caching behaviour applied to every launched plugin process.
type LauncherOptions struct {
	// CacheEnabled controls the plugin-side query cache at the process level. Since v1 sends no
	// quals, the cache's subset-matching behaviour is exact rather than dangerous (see plan notes),
	// so it is safe to default this to true as a throttling mitigation - it absorbs repeat scans
	// and coalesces concurrent identical scans into one API traversal.
	CacheEnabled    bool
	CacheTTLSeconds int64
	CacheMaxSizeMb  int64

	// RequireRateLimiter, if true, refuses to start reading from a plugin that has neither
	// plugin-defined nor user-configured rate limiters - i.e. one that would be completely
	// unthrottled when driven directly.
	RequireRateLimiter bool

	// Warnf receives startup warnings (e.g. "no rate limiters configured"). May be nil.
	Warnf func(format string, args ...interface{})
}

type pluginClient struct {
	goClient *goplugin.Client
	client   *sdkgrpc.PluginClient
	schemas  map[string]*sdkproto.Schema // cached GetSchema response, keyed by connection name
}

// Launcher owns plugin OS processes started directly by this package. It is safe for
// concurrent use - concurrent ExecuteTable calls against the same connection share one
// plugin process (and therefore share its rate limiters), exactly as intended.
type Launcher struct {
	opts LauncherOptions
	log  hclog.Logger

	mu      sync.Mutex
	clients map[string]*pluginClient // keyed by resolved plugin image ref
}

// NewLauncher creates a Launcher. No plugin processes are started until a connection is
// actually used.
func NewLauncher(opts LauncherOptions) *Launcher {
	return &Launcher{
		opts:    opts,
		log:     newPluginLogger(),
		clients: map[string]*pluginClient{},
	}
}

func newPluginLogger() hclog.Logger {
	// mirrors cmd/plugin_manager.go's createPluginManagerLog(), so plugin logs from this
	// package end up in the same log directory/format as plugin logs from the normal service.
	writer := sdklogging.NewUnescapeNewlineWriter(logging.NewRotatingLogWriter(filepaths.EnsureLogDir(), "plugintable"))
	return sdklogging.NewLogger(&hclog.LoggerOptions{
		Output:     writer,
		TimeFn:     func() time.Time { return time.Now().UTC() },
		TimeFormat: "2006-01-02 15:04:05.000 UTC",
	})
}

// Close kills every plugin process started by this Launcher.
func (l *Launcher) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.clients {
		c.goClient.Kill()
	}
	l.clients = map[string]*pluginClient{}
}

// resolveConnection looks up a connection name against the loaded HCL config and its
// resolved plugin instance. Aggregator connections are rejected: the SDK does not fan out
// Execute calls to an aggregator's children, and the aggregator's Connection object has no
// parsed config, so driving one directly is either a hard failure or (worse) a silent
// wrong-account credential fallback.
func (l *Launcher) resolveConnection(connectionName string) (*modconfig.SteampipeConnection, *ppplugin.Plugin, error) {
	conn, ok := steampipeconfig.GlobalConfig.Connections[connectionName]
	if !ok {
		return nil, nil, newValidationError("connection %q not found in config", connectionName)
	}
	if conn.Error != nil {
		return nil, nil, newValidationError("connection %q has a configuration error: %s", connectionName, conn.Error.Error())
	}
	if conn.Type == modconfig.ConnectionTypeAggregator {
		return nil, nil, newValidationError("connection %q is an aggregator, which is not supported here - query one of its child connections directly", connectionName)
	}
	if conn.PluginInstance == nil {
		return nil, nil, newValidationError("connection %q has no resolved plugin instance (is its plugin installed?)", connectionName)
	}
	pluginInstance, ok := steampipeconfig.GlobalConfig.PluginsInstances[*conn.PluginInstance]
	if !ok {
		return nil, nil, newValidationError("no plugin config found for connection %q", connectionName)
	}
	return conn, pluginInstance, nil
}

// getClient returns a ready-to-use plugin client for the connection, starting the plugin
// process and running the full init RPC sequence on first use. Subsequent calls for
// connections sharing the same plugin image ref reuse the same process.
func (l *Launcher) getClient(connectionName string) (*sdkgrpc.PluginClient, *modconfig.SteampipeConnection, error) {
	conn, pluginInstance, err := l.resolveConnection(connectionName)
	if err != nil {
		return nil, nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if c, ok := l.clients[conn.Plugin]; ok && !c.goClient.Exited() {
		return c.client, conn, nil
	}

	pluginPath := ""
	if conn.PluginPath != nil {
		pluginPath = *conn.PluginPath
	} else {
		p, err := pfilepaths.GetPluginPath(conn.Plugin, conn.PluginAlias)
		if err != nil {
			return nil, nil, fmt.Errorf("could not resolve plugin binary for connection %q: %w", connectionName, err)
		}
		pluginPath = p
	}

	cmd := exec.Command(pluginPath)
	setPluginMaxMemory(pluginInstance, cmd)

	startTimeout := time.Duration(viper.GetInt64(pconstants.ArgPluginStartTimeout)) * time.Second
	goClient := goplugin.NewClient(&goplugin.ClientConfig{
		HandshakeConfig:  sdkshared.Handshake,
		Plugins:          map[string]goplugin.Plugin{conn.Plugin: &sdkshared.WrapperPlugin{}},
		Cmd:              cmd,
		AllowedProtocols: []goplugin.Protocol{goplugin.ProtocolGRPC},
		StartTimeout:     startTimeout,
		Logger:           l.log,
	})
	if _, err := goClient.Start(); err != nil {
		return nil, nil, fmt.Errorf("failed to start plugin for connection %q: %w", connectionName, err)
	}

	client, err := sdkgrpc.NewPluginClient(goClient, conn.Plugin)
	if err != nil {
		goClient.Kill()
		return nil, nil, err
	}

	if err := l.initPlugin(client, conn, pluginInstance); err != nil {
		goClient.Kill()
		return nil, nil, err
	}

	l.clients[conn.Plugin] = &pluginClient{goClient: goClient, client: client, schemas: map[string]*sdkproto.Schema{}}
	return client, conn, nil
}

// setPluginMaxMemory replicates pkg/pluginmanager_service/plugin_manager.go's
// setPluginMaxMemory verbatim: without it, GOMEMLIMIT is unbounded and the plugin can balloon
// freely on a large table scan.
func setPluginMaxMemory(pluginInstance *ppplugin.Plugin, cmd *exec.Cmd) {
	maxMemoryBytes := pluginInstance.GetMaxMemoryBytes()
	if maxMemoryBytes == 0 && viper.IsSet(pconstants.ArgMemoryMaxMbPlugin) {
		maxMemoryBytes = viper.GetInt64(pconstants.ArgMemoryMaxMbPlugin) * 1024 * 1024
	}
	if maxMemoryBytes != 0 {
		cmd.Env = append(os.Environ(), fmt.Sprintf("GOMEMLIMIT=%d", maxMemoryBytes))
	}
}

// initPlugin runs the RPC sequence a freshly-started plugin process needs before Execute can
// be safely called. Order matters:
//  1. GetSupportedOperations - abort if the plugin is too old to support multiple connections.
//  2. SetAllConnectionConfigs with MaxCacheSizeMb=-1 - a sentinel that defers cache creation to
//     step 3. Skipping step 3 after this leaves the plugin's internal query cache pointer nil,
//     which nil-derefs on every subsequent Execute call.
//  3. SetCacheOptions - mandatory given step 2's -1, and the only way to reach a specific
//     Enabled value (SetAllConnectionConfigs alone always hardcodes cache-enabled=true).
//  4. GetRateLimiters (diagnostic) + SetRateLimiters - pushes user-configured HCL rate
//     limiters down; skipping this doesn't remove plugin-authored limiters, but silently drops
//     the user's only tuning lever, and if the plugin defines none either, reads/writes to the
//     underlying API are completely unthrottled.
func (l *Launcher) initPlugin(client *sdkgrpc.PluginClient, conn *modconfig.SteampipeConnection, pluginInstance *ppplugin.Plugin) error {
	supportedOps, err := client.GetSupportedOperations()
	if err != nil || supportedOps == nil {
		supportedOps = &sdkproto.GetSupportedOperationsResponse{}
	}
	if !supportedOps.MultipleConnections {
		return fmt.Errorf("plugin %q is too old (does not support multiple connections)", conn.Plugin)
	}

	setResp, err := client.SetAllConnectionConfigs(&sdkproto.SetAllConnectionConfigsRequest{
		Configs: []*sdkproto.ConnectionConfig{{
			Connection:      conn.Name,
			Plugin:          conn.Plugin,
			PluginShortName: conn.PluginAlias,
			Config:          conn.Config,
			PluginInstance:  pluginInstance.Instance,
		}},
		MaxCacheSizeMb: -1,
	})
	if err != nil {
		return fmt.Errorf("failed to set connection config for %q: %w", conn.Name, err)
	}
	if len(setResp.FailedConnections) > 0 {
		return fmt.Errorf("plugin rejected connection config: %v", setResp.FailedConnections)
	}

	if _, err := client.SetCacheOptions(&sdkproto.SetCacheOptionsRequest{
		Enabled:   l.opts.CacheEnabled,
		Ttl:       l.opts.CacheTTLSeconds,
		MaxSizeMb: l.opts.CacheMaxSizeMb,
	}); err != nil {
		return fmt.Errorf("failed to set cache options for %q: %w", conn.Plugin, err)
	}

	if supportedOps.RateLimiters {
		if err := l.setupRateLimiters(client, pluginInstance); err != nil {
			return err
		}
	} else if l.opts.RequireRateLimiter {
		return fmt.Errorf("plugin %q does not support rate limiters, and --%s was set", conn.Plugin, constants.ArgRequireRateLimiter)
	}

	return nil
}

func (l *Launcher) setupRateLimiters(client *sdkgrpc.PluginClient, pluginInstance *ppplugin.Plugin) error {
	// diagnostic: does the plugin define any rate limiters of its own?
	pluginDefined, err := client.GetRateLimiters(&sdkproto.GetRateLimitersRequest{})
	hasPluginLimiters := err == nil && pluginDefined != nil && len(pluginDefined.Definitions) > 0
	hasUserLimiters := len(pluginInstance.Limiters) > 0

	if !hasPluginLimiters && !hasUserLimiters {
		msg := fmt.Sprintf(
			"plugin %q defines no rate limiters and none are configured - API calls will be unthrottled.\n"+
				"Add a limiter block to your config, e.g.:\n"+
				"  plugin \"%s\" { limiter \"%s_global\" { bucket_size = 100  fill_rate = 50 } }",
			pluginInstance.Plugin, pluginInstance.Instance, pluginInstance.Instance)
		if l.opts.RequireRateLimiter {
			return fmt.Errorf("%s", msg)
		}
		if l.opts.Warnf != nil {
			l.opts.Warnf("WARNING: %s", msg)
		}
	}

	if !hasUserLimiters {
		// nothing to push - any plugin-authored limiters remain in effect automatically
		return nil
	}

	defs := make([]*sdkproto.RateLimiterDefinition, 0, len(pluginInstance.Limiters))
	for _, rl := range pluginInstance.Limiters {
		defs = append(defs, rateLimiterAsProto(rl))
	}
	_, err = client.SetRateLimiters(&sdkproto.SetRateLimitersRequest{Definitions: defs})
	return err
}
