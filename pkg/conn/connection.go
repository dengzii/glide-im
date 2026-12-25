package conn

import (
	"errors"
)

var (
	ErrForciblyClosed   = errors.New("connection was forcibly closed")
	ErrClosed           = errors.New("closed")
	ErrConnectionClosed = errors.New("connection closed")
	ErrBadPackage       = errors.New("bad package data")
	ErrReadTimeout      = errors.New("i/o timeout")
)

// ConnectionInfo describes the remote endpoint of a connection.
type ConnectionInfo struct {
	Ip   string
	Port int
	Addr string
}

// Connection is a message-oriented network connection, such as WebSocket or TCP.
// Implementations return one complete message payload from each Read call.
type Connection interface {
	// Write sends one complete message payload.
	Write(data []byte) error
	// Read blocks until a complete message payload is available.
	Read() ([]byte, error)
	// Close closes the connection and unblocks pending I/O.
	Close() error
	// GetConnInfo returns information about the remote endpoint.
	GetConnInfo() *ConnectionInfo
}

// ConnectionProxy delegates to a Connection and adds optional capabilities,
// such as batched writes, without changing the Connection interface.
type ConnectionProxy struct {
	conn Connection
}

func (c ConnectionProxy) Write(data []byte) error {
	return c.conn.Write(data)
}

// WriteBatch uses the underlying connection's batch capability when available;
// otherwise it writes payloads sequentially. If a fallback write fails, later
// payloads are not attempted and the error is returned.
func (c ConnectionProxy) WriteBatch(payloads [][]byte) error {
	if bw, ok := c.conn.(interface{ WriteBatch([][]byte) error }); ok {
		return bw.WriteBatch(payloads)
	}
	for _, p := range payloads {
		if err := c.conn.Write(p); err != nil {
			return err
		}
	}
	return nil
}

func (c ConnectionProxy) Read() ([]byte, error) {
	return c.conn.Read()
}

func (c ConnectionProxy) Close() error {
	return c.conn.Close()
}

func (c ConnectionProxy) GetConnInfo() *ConnectionInfo {
	return c.conn.GetConnInfo()
}
