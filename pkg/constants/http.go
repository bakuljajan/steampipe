package constants

// HTTP API server defaults and arg names.
//
// These power `steampipe api-server` and `steampipe table`, which read plugin table data
// directly (no Postgres, no FDW, no plugin-manager daemon involved).
const (
	HTTPServerDefaultPort            = 9194 // next after DatabaseDefaultPort=9193
	HTTPServerDefaultListenAddresses = "localhost"

	ArgHTTPPort            = "http-port"
	ArgHTTPListenAddresses = "http-listen"

	// ArgMaxConcurrentQueries caps in-flight table reads on the api-server. Bypassing the
	// plugin-manager daemon means we also bypass its protections - the plugin SDK's per-Execute
	// concurrency caps (STEAMPIPE_MAX_CONCURRENT_ROWS / STEAMPIPE_MAX_CONCURRENT_CONNECTIONS)
	// multiply across concurrent requests, so this flag is the only backstop against an
	// unbounded number of simultaneous scans against a single (possibly unthrottled) plugin.
	ArgMaxConcurrentQueries = "max-concurrent-queries"

	// ArgNoCache disables the plugin-side query cache. The cache is a throttling mitigation
	// (it absorbs repeat/concurrent identical scans) so this should be used sparingly.
	ArgNoCache = "no-cache"

	// ArgRequireRateLimiter refuses to start reading from a plugin that has neither
	// plugin-authored nor user-configured rate limiters, since such a plugin is otherwise
	// completely unthrottled when driven directly (no plugin-manager daemon protecting it).
	ArgRequireRateLimiter = "require-rate-limiter"
)
