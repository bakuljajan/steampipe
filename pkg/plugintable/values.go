package plugintable

import (
	"encoding/json"
	"fmt"

	sdkproto "github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
)

// unwrapColumn converts a plugin gRPC Column oneof into a plain Go value suitable for JSON
// encoding. It errors on any unhandled variant rather than silently returning nil, since a
// silently-dropped value would be indistinguishable from a genuine NULL.
func unwrapColumn(c *sdkproto.Column) (interface{}, error) {
	if c == nil || c.Value == nil {
		return nil, nil
	}
	switch v := c.Value.(type) {
	case *sdkproto.Column_NullValue:
		return nil, nil
	case *sdkproto.Column_DoubleValue:
		return v.DoubleValue, nil
	case *sdkproto.Column_IntValue:
		return v.IntValue, nil
	case *sdkproto.Column_StringValue:
		return v.StringValue, nil
	case *sdkproto.Column_BoolValue:
		return v.BoolValue, nil
	case *sdkproto.Column_JsonValue:
		var out interface{}
		if err := json.Unmarshal(v.JsonValue, &out); err != nil {
			return nil, fmt.Errorf("failed to unmarshal JSON column value: %w", err)
		}
		return out, nil
	case *sdkproto.Column_TimestampValue:
		if v.TimestampValue == nil {
			return nil, nil
		}
		return v.TimestampValue.AsTime(), nil
	case *sdkproto.Column_IpAddrValue:
		return v.IpAddrValue, nil
	case *sdkproto.Column_CidrRangeValue:
		return v.CidrRangeValue, nil
	case *sdkproto.Column_LtreeValue:
		return v.LtreeValue, nil
	default:
		return nil, fmt.Errorf("unhandled column value type %T", v)
	}
}
