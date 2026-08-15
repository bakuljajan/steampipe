package runtime

import (
	"fmt"
	"time"

	"github.com/turbot/go-kit/helpers"
)

// ExecutionID is a short, process-lifetime-unique identifier used to distinguish log lines and
// spinner labels across concurrent steampipe invocations.
var ExecutionID = helpers.GetMD5Hash(fmt.Sprintf("%d", time.Now().Nanosecond()))[:4]
