package conn

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// WsServerOptions controls the deadlines applied to each WebSocket read and write.
type WsServerOptions struct {
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
}

type WsServer struct {
	options  *WsServerOptions
	upgrader websocket.Upgrader
	handler  ConnectionHandler
	httpSrv  *http.Server
}

// NewWsServer creates a WebSocket server listening on the /ws endpoint.
// Nil options select the default read and write timeouts.
func NewWsServer(options *WsServerOptions) *WsServer {

	if options == nil {
		options = &WsServerOptions{
			ReadTimeout:  8 * time.Minute,
			WriteTimeout: 8 * time.Minute,
		}
	}
	ws := new(WsServer)
	ws.options = options
	ws.upgrader = websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 65536,
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}
	return ws
}

func (ws *WsServer) handleWebSocketRequest(writer http.ResponseWriter, request *http.Request) {

	conn, err := ws.upgrader.Upgrade(writer, request, nil)
	if err != nil {
		// logger.E("upgrade http to ws error", err)
		return
	}
	// gorilla does not disable Nagle. Without TCP_NODELAY, back-to-back small
	// writes (ack.message + chat delivery) stall until the peer ACKs, which a
	// delayed-ACK client may withhold for tens of milliseconds.
	if tcp, ok := conn.NetConn().(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}

	proxy := ConnectionProxy{
		conn: NewWsConnection(conn, ws.options),
	}
	ws.handler(proxy)
}

func (ws *WsServer) SetConnHandler(handler ConnectionHandler) {
	ws.handler = handler
}

func (ws *WsServer) Run(host string, port int) error {
	// Use a dedicated mux instead of http.DefaultMux so multiple servers can run
	// in the same process without conflicting on the global registry.
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", ws.handleWebSocketRequest)

	ws.httpSrv = &http.Server{
		Addr:    fmt.Sprintf("%s:%d", host, port),
		Handler: mux,
	}
	err := ws.httpSrv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Shutdown gracefully stops the HTTP server, waiting for active connections to
// finish within the context deadline.
func (ws *WsServer) Shutdown(ctx context.Context) error {
	if ws.httpSrv == nil {
		return nil
	}
	return ws.httpSrv.Shutdown(ctx)
}
