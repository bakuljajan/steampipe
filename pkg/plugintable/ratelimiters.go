package plugintable

import (
	ppplugin "github.com/turbot/pipe-fittings/v2/plugin"
	sdkproto "github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
)

// rateLimiterAsProto converts a parsed HCL rate limiter block into the plugin gRPC wire
// format. This is deliberately re-implemented here (identical to
// pkg/pluginmanager_service.RateLimiterAsProto) rather than imported from that package, which
// pulls in the Postgres-backed plugin manager and would defeat the point of this package.
func rateLimiterAsProto(l *ppplugin.RateLimiter) *sdkproto.RateLimiterDefinition {
	res := &sdkproto.RateLimiterDefinition{
		Name:  l.Name,
		Scope: l.Scope,
	}
	if l.MaxConcurrency != nil {
		res.MaxConcurrency = *l.MaxConcurrency
	}
	if l.BucketSize != nil {
		res.BucketSize = *l.BucketSize
	}
	if l.FillRate != nil {
		res.FillRate = *l.FillRate
	}
	if l.Where != nil {
		res.Where = *l.Where
	}
	return res
}
