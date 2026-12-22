package gate

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/glide-im/glide/pkg/conn"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

// Gateway is the basic and common interface for all gate implementations.
// As the basic gate, it is used to provide a common gate interface for other modules to interact with the gate.
type Gateway interface {

	// SetClientID sets the client id with the new id.
	SetClientID(old ID, new_ ID) error

	UpdateClient(id ID, info *ClientSecrets) error

	// ExitClient exits the client with the given id.
	ExitClient(id ID) error

	// EnqueueMessage enqueues the message to the client with the given id.
	EnqueueMessage(id ID, message *messages.GlideMessage) error
}

// Server is the interface for the gateway server, which is used to handle and manager client connections.
type Server interface {
	Gateway

	// SetMessageHandler sets the client message handler.
	SetMessageHandler(h MessageHandler)

	// HandleConnection handles the new client connection and returns the random and temporary id set for the connection.
	HandleConnection(c conn.Connection) ID

	Run() error
}

// MessageHandler used to handle messages from the gate.
type MessageHandler func(cliInfo *Info, message *messages.GlideMessage)

// DefaultGateway is gateway default implements.
type DefaultGateway interface {
	Gateway

	GetClient(id ID) Client

	GetAll() map[ID]Info

	SetMessageHandler(h MessageHandler)

	AddClient(cs Client)
}

type Options struct {
	// ID is the gateway id.
	ID string
	// SecretKey is the secret key used to encrypt and decrypt authentication token.
	SecretKey string
	// MaxMessageConcurrency is deprecated and no longer used: messages are enqueued
	// directly to each client's ordered queue. Kept for API compatibility.
	MaxMessageConcurrency int

	// Optional collaborators for dependency injection (mainly for tests).
	// Nil fields fall back to production defaults.
	Clock  Clock
	Codec  messages.Codec
	Reader MessageReader
}

var _ DefaultGateway = (*Impl)(nil)

type Impl struct {
	id string

	// clients is a map of all connected clients
	clients map[ID]Client
	mu      sync.RWMutex

	// msgHandler client message handler, guarded by mu
	msgHandler MessageHandler

	authenticator *Authenticator

	// d holds the injected collaborators used when creating clients.
	d deps
}

func NewServer(options *Options) (*Impl, error) {
	if options == nil {
		return nil, errors.New("gate: nil options")
	}
	d := deps{reader: options.Reader, codec: options.Codec, clock: options.Clock}.withDefaults()
	ret := &Impl{
		id:      options.ID,
		clients: map[ID]Client{},
		d:       d,
	}
	if options.SecretKey != "" {
		ret.authenticator = NewAuthenticator(ret, options.SecretKey)
		ret.authenticator.clock = d.clock
		ret.authenticator.tempID = d.tempID
	}
	return ret, nil
}

// GetClient returns the client with specified id
func (c *Impl) GetClient(id ID) Client {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.clients[id]
}

// GetAll returns all clients in the gateway.
func (c *Impl) GetAll() map[ID]Info {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := map[ID]Info{}
	for id, client := range c.clients {
		result[id] = client.GetInfo()
	}
	return result
}

func (c *Impl) SetMessageHandler(h MessageHandler) {
	c.mu.Lock()
	c.msgHandler = h
	c.mu.Unlock()
}

// notify invokes the message handler outside of any gateway lock, so the handler
// may safely call back into the gateway (EnqueueMessage/GetClient/...) without
// deadlocking on the non-reentrant RWMutex.
func (c *Impl) notify(info *Info, msg *messages.GlideMessage) {
	c.mu.RLock()
	h := c.msgHandler
	c.mu.RUnlock()
	if h != nil {
		h(info, msg)
	}
}

func (c *Impl) UpdateClient(id ID, info *ClientSecrets) error {
	id.SetGateway(c.id)

	c.mu.RLock()
	cli, ok := c.clients[id]
	c.mu.RUnlock()
	if !ok || cli == nil {
		return ErrClientNotExist
	}

	dc, ok := cli.(DefaultClient)
	if !ok {
		return errors.New("gate: client does not support credentials")
	}
	credentials := dc.GetCredentials()
	if credentials == nil {
		return ErrClientNotAuthenticated
	}
	// copy-on-write: never mutate the shared credentials object in place.
	newCred := *credentials
	if info != nil {
		secrets := *info
		newCred.Secrets = &secrets
	}
	dc.SetCredentials(&newCred)
	logger.D("gateway", "update client %s secrets", id)
	return nil
}

func (c *Impl) AddClient(cs Client) {
	id := cs.GetInfo().ID
	id.SetGateway(c.id)

	if dc, ok := cs.(DefaultClient); ok {
		dc.AddMessageInterceptor(c.interceptClientMessage)
	}
	info := cs.GetInfo()

	c.mu.Lock()
	old := c.clients[id]
	c.clients[id] = cs
	c.mu.Unlock()

	// Defensive: if a client with the same ID already exists, detach and exit the
	// old connection instead of silently leaking it. Clearing its ID first keeps
	// old.Exit from removing the newly added client by ID.
	if old != nil && old != cs {
		oldInfo := old.GetInfo()
		logger.W("gateway", "duplicate client id %s, replacing old connection", id)
		old.SetID("")
		old.Exit()
		c.notify(&oldInfo, messages.NewMessage(0, messages.ActionInternalOffline, id))
	}

	c.notify(&info, messages.NewMessage(0, messages.ActionInternalOnline, id))
}

// SetClientID replace the oldID with newID of the client.
// If the oldID is not exist, return ErrClientNotExist.
// If the newID is existed, return ErrClientAlreadyExist.
func (c *Impl) SetClientID(oldID, newID ID) error {
	oldID.SetGateway(c.id)
	newID.SetGateway(c.id)

	c.mu.Lock()
	cli, ok := c.clients[oldID]
	if !ok || cli == nil {
		c.mu.Unlock()
		return ErrClientNotExist
	}
	if cliLogged, exist := c.clients[newID]; exist && cliLogged != nil {
		c.mu.Unlock()
		return ErrClientAlreadyExist
	}

	oldInfo := cli.GetInfo()
	cli.SetID(newID)
	newInfo := cli.GetInfo()
	delete(c.clients, oldID)
	// Insert the new ID before notifying, so there is no window where the client
	// is unreachable under its new ID.
	c.clients[newID] = cli
	c.mu.Unlock()

	c.notify(&oldInfo, messages.NewMessage(0, messages.ActionInternalOffline, oldID))
	c.notify(&newInfo, messages.NewMessage(0, messages.ActionInternalOnline, newID))
	return nil
}

// ExitClient close the client with the specified id.
// If the client is not exist, return ErrClientNotExist.
func (c *Impl) ExitClient(id ID) error {
	id.SetGateway(c.id)

	c.mu.Lock()
	cli, ok := c.clients[id]
	if !ok || cli == nil {
		c.mu.Unlock()
		return ErrClientNotExist
	}
	info := cli.GetInfo()
	delete(c.clients, id)
	c.mu.Unlock()

	// Clear the ID before Exit so the client's self-exit does not call back into
	// ExitClient for the same ID.
	cli.SetID("")
	c.notify(&info, messages.NewMessage(0, messages.ActionInternalOffline, id))
	cli.Exit()
	return nil
}

// EnqueueMessage to the client with the specified id.
// Messages are enqueued directly to the client's ordered queue (no worker pool),
// preserving per-client FIFO ordering.
func (c *Impl) EnqueueMessage(id ID, msg *messages.GlideMessage) error {
	id.SetGateway(c.id)

	c.mu.RLock()
	cli, ok := c.clients[id]
	c.mu.RUnlock()
	if !ok || cli == nil {
		return ErrClientNotExist
	}
	return cli.EnqueueMessage(msg)
}

func (c *Impl) interceptClientMessage(dc DefaultClient, m *messages.GlideMessage) bool {
	if c.authenticator == nil {
		return false
	}
	if m.Action == messages.ActionAuthenticate {
		return c.authenticator.ClientAuthMessageInterceptor(dc, m)
	}
	return c.authenticator.MessageInterceptor(dc, m)
}

// Shutdown exits all connected clients gracefully.
func (c *Impl) Shutdown() {
	for id := range c.GetAll() {
		_ = c.ExitClient(id)
	}
}

const (
	wsReadTimeout       = time.Minute * 3
	wsWriteTimeout      = time.Minute * 3
	wsHeartbeatInterval = time.Second * 30
)

type WebsocketGatewayServer struct {
	gateId    string
	addr      string
	port      int
	server    conn.Server
	decorator DefaultGateway
	h         MessageHandler
	d         deps
}

func NewWebsocketServer(gateId string, addr string, port int, secretKey string) (*WebsocketGatewayServer, error) {
	decorator, err := NewServer(&Options{
		ID:        gateId,
		SecretKey: secretKey,
	})
	if err != nil {
		return nil, err
	}
	srv := &WebsocketGatewayServer{
		gateId:    gateId,
		addr:      addr,
		port:      port,
		decorator: decorator,
		d:         decorator.d,
		server: conn.NewWsServer(&conn.WsServerOptions{
			ReadTimeout:  wsReadTimeout,
			WriteTimeout: wsWriteTimeout,
		}),
	}
	return srv, nil
}

func (w *WebsocketGatewayServer) SetMessageHandler(h MessageHandler) {
	w.h = h
	w.decorator.SetMessageHandler(h)
}

func (w *WebsocketGatewayServer) HandleConnection(c conn.Connection) ID {
	// 获取一个临时 uid 标识这个连接
	id, err := w.d.tempID(w.gateId)
	if err != nil {
		logger.E("[gateway] gen temp id error: %v", err)
		_ = c.Close()
		return ""
	}
	ret := newClientWithDeps(c, w, w.h, &ClientConfig{
		HeartbeatLostLimit:      defaultHeartbeatLostLimit,
		ClientHeartbeatDuration: wsHeartbeatInterval,
		ServerHeartbeatDuration: wsHeartbeatInterval,
		CloseImmediately:        false,
	}, w.d)
	ret.SetID(id)
	w.decorator.AddClient(ret)

	hello := messages.ServerHello{
		TempID:            id.UID(),
		HeartbeatInterval: int(wsHeartbeatInterval.Seconds()),
	}
	// Enqueue hello before Run so it is the first message written to the client.
	_ = ret.EnqueueMessage(messages.NewMessage(0, messages.ActionHello, hello))

	// 开始处理连接的消息
	ret.Run()

	return id
}

func (w *WebsocketGatewayServer) Run() error {
	w.server.SetConnHandler(func(conn conn.Connection) {
		w.HandleConnection(conn)
	})
	return w.server.Run(w.addr, w.port)
}

// Shutdown gracefully exits all clients and stops the underlying server.
func (w *WebsocketGatewayServer) Shutdown(ctx context.Context) error {
	if s, ok := w.decorator.(interface{ Shutdown() }); ok {
		s.Shutdown()
	}
	if s, ok := w.server.(interface{ Shutdown(context.Context) error }); ok {
		return s.Shutdown(ctx)
	}
	return nil
}

func (w *WebsocketGatewayServer) GetClient(id ID) Client {
	return w.decorator.GetClient(id)
}

func (w *WebsocketGatewayServer) GetAll() map[ID]Info {
	return w.decorator.GetAll()
}

func (w *WebsocketGatewayServer) AddClient(cs Client) {
	w.decorator.AddClient(cs)
}

func (w *WebsocketGatewayServer) SetClientID(old ID, new_ ID) error {
	return w.decorator.SetClientID(old, new_)
}

func (w *WebsocketGatewayServer) UpdateClient(id ID, info *ClientSecrets) error {
	return w.decorator.UpdateClient(id, info)
}

func (w *WebsocketGatewayServer) ExitClient(id ID) error {
	return w.decorator.ExitClient(id)
}

func (w *WebsocketGatewayServer) EnqueueMessage(id ID, message *messages.GlideMessage) error {
	return w.decorator.EnqueueMessage(id, message)
}
