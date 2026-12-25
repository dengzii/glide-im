package conn

// ConnectionHandler receives an accepted connection. Implementations typically
// hand it to a gateway, which then owns its read and write lifecycle.
type ConnectionHandler func(conn Connection)

// Server accepts network connections and dispatches them to a ConnectionHandler.
type Server interface {
	SetConnHandler(handler ConnectionHandler)
	Run(host string, port int) error
}
