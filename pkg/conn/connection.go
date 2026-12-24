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

type ConnectionInfo struct {
	Ip   string
	Port int
	Addr string
}

// Connection expression a network keep-alive connection, WebSocket, tcp etc
type Connection interface {
	// Write message to the connection.
	Write(data []byte) error
	// Read message from the connection.
	Read() ([]byte, error)
	// Close the connection.
	Close() error
	// GetConnInfo return the connection info
	GetConnInfo() *ConnectionInfo
}

// ConnectionProxy expression a binder of Connection.
type ConnectionProxy struct {
	conn Connection
}

func (c ConnectionProxy) Write(data []byte) error {
	return c.conn.Write(data)
}

// WriteBatch writes multiple pre-encoded frames in one operation when the
// underlying connection supports it; otherwise it falls back to per-frame
// writes.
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
