package gate

import "errors"

// Sentinel errors returned by the gateway and clients. Prefer errors.Is to
// compare them; the Is* helpers below also accept string-equivalent errors so
// that errors reconstructed across RPC boundaries keep working.
var (
	ErrClientClosed           = errors.New("client closed")
	ErrClientNotExist         = errors.New("client does not exist")
	ErrClientAlreadyExist     = errors.New("id already exist")
	ErrClientNotAuthenticated = errors.New("client not authenticated")
	ErrQueueFull              = errors.New("client message queue is full")
)

// Legacy string forms kept for compatibility with string-based checks.
const (
	errClientClosed       = "client closed"
	errClientNotExist     = "client does not exist"
	errClientAlreadyExist = "id already exist"
)

func IsClientClosed(err error) bool {
	return errors.Is(err, ErrClientClosed) || matchErrMsg(err, errClientClosed)
}

func IsClientNotExist(err error) bool {
	return errors.Is(err, ErrClientNotExist) || matchErrMsg(err, errClientNotExist)
}

// IsIDAlreadyExist reports whether err indicates that a requested client ID is
// already registered, including errors reconstructed across RPC boundaries.
func IsIDAlreadyExist(err error) bool {
	return errors.Is(err, ErrClientAlreadyExist) || matchErrMsg(err, errClientAlreadyExist)
}

func matchErrMsg(err error, msg string) bool {
	return err != nil && err.Error() == msg
}
