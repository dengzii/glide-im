package conn

import (
	"encoding/binary"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type WsConnection struct {
	options *WsServerOptions
	conn    *websocket.Conn
}

func NewWsConnection(conn *websocket.Conn, options *WsServerOptions) *WsConnection {
	if options == nil {
		options = &WsServerOptions{
			ReadTimeout:  8 * time.Minute,
			WriteTimeout: 8 * time.Minute,
		}
	}
	c := new(WsConnection)
	c.conn = conn
	c.options = options
	c.conn.SetCloseHandler(func(code int, text string) error {
		return ErrClosed
	})
	// Glide keeps connections alive with application-level heartbeats. Swallow
	// WS pings without writing a pong so the read path never writes concurrently
	// with runWrite's batched raw writes (gorilla's auto-pong would otherwise
	// race the single-writer invariant WriteBatch relies on).
	c.conn.SetPingHandler(func(string) error { return nil })
	return c
}

// frameBufPool reuses batch frame buffers across writes.
var frameBufPool = sync.Pool{
	New: func() interface{} {
		b := make([]byte, 0, 4096)
		return &b
	},
}

// appendTextFrame appends one unmasked server→client text frame (FIN set).
func appendTextFrame(dst, payload []byte) []byte {
	dst = append(dst, 0x81)
	n := len(payload)
	switch {
	case n < 126:
		dst = append(dst, byte(n))
	case n <= 0xFFFF:
		dst = append(dst, 126, byte(n>>8), byte(n))
	default:
		var ext [8]byte
		binary.BigEndian.PutUint64(ext[:], uint64(n))
		dst = append(dst, 127)
		dst = append(dst, ext[:]...)
	}
	return append(dst, payload...)
}

// WriteBatch writes multiple text frames in a single underlying write, cutting
// one syscall per coalesced message. Frames are self-delimiting, so
// concatenation is valid WebSocket. The caller must be the connection's sole
// writer (UserClient.runWrite); control-frame replies are suppressed at
// construction to preserve that invariant.
func (c *WsConnection) WriteBatch(payloads [][]byte) error {
	deadLine := time.Now().Add(c.options.WriteTimeout)
	_ = c.conn.SetWriteDeadline(deadLine)

	bufp := frameBufPool.Get().(*[]byte)
	b := (*bufp)[:0]
	for _, p := range payloads {
		b = appendTextFrame(b, p)
	}
	_, err := c.conn.NetConn().Write(b)
	*bufp = b
	frameBufPool.Put(bufp)
	return c.wrapError(err)
}

func (c *WsConnection) Write(data []byte) error {
	deadLine := time.Now().Add(c.options.WriteTimeout)
	_ = c.conn.SetWriteDeadline(deadLine)

	err := c.conn.WriteMessage(websocket.TextMessage, data)
	return c.wrapError(err)
}

func (c *WsConnection) Read() ([]byte, error) {

	deadLine := time.Now().Add(c.options.ReadTimeout)
	_ = c.conn.SetReadDeadline(deadLine)

	msgType, bytes, err := c.conn.ReadMessage()
	if err != nil {
		return nil, c.wrapError(err)
	}

	switch msgType {
	case websocket.TextMessage:
	case websocket.PingMessage:
	case websocket.BinaryMessage:
	default:
		return nil, ErrBadPackage
	}

	return bytes, err
}

func (c *WsConnection) Close() error {
	return c.wrapError(c.conn.Close())
}

func (c *WsConnection) GetConnInfo() *ConnectionInfo {
	c.conn.NetConn()
	remoteAddr := c.conn.RemoteAddr().(*net.TCPAddr)
	info := ConnectionInfo{
		Ip:   remoteAddr.IP.String(),
		Port: remoteAddr.Port,
		Addr: c.conn.RemoteAddr().String(),
	}
	return &info
}

func (c *WsConnection) wrapError(err error) error {
	if err == nil {
		return nil
	}
	if websocket.IsUnexpectedCloseError(err) {
		return ErrClosed
	}
	if websocket.IsCloseError(err) {
		return ErrClosed
	}
	if strings.Contains(err.Error(), "An existing connection was forcibly closed by the remote host") {
		_ = c.conn.Close()
		return ErrClosed
	}
	if strings.Contains(err.Error(), "use of closed network conn") {
		_ = c.conn.Close()
		return ErrClosed
	}
	if strings.Contains(err.Error(), "i/o timeout") {
		return ErrReadTimeout
	}
	return err
}
