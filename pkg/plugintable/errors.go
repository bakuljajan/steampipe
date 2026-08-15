package plugintable

import "fmt"

// ValidationError indicates a problem with the caller's input (unknown connection, table or
// column, or an unsupported connection type) as opposed to a failure actually communicating
// with the plugin process. Callers can use errors.As to distinguish the two and choose an
// appropriate response (e.g. HTTP 400 vs 500/502).
type ValidationError struct {
	msg string
}

func (e *ValidationError) Error() string { return e.msg }

func newValidationError(format string, args ...interface{}) error {
	return &ValidationError{msg: fmt.Sprintf(format, args...)}
}
