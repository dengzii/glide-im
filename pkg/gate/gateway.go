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

// Gateway routes messages and lifecycle operations to connected clients.
type Gateway interface {
	// SetClientID atomically replaces oldID with newID while preserving the client.
	SetClientID(old ID, new_ ID) error

	// UpdateClient replaces the client's delivery and presence secrets.
	UpdateClient(id ID, info *ClientSecrets) error

	// ExitClient disconnects the client with the given ID.
	ExitClient(id ID) error

	// EnqueueMessage queues a message for the client with the given ID.
	EnqueueMessage(id ID, message *messages.GlideMessage) error
}

// Server accepts connections and dispatches inbound messages to a MessageHandler.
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

// DefaultGateway adds client inspection and registration to Gateway.
type DefaultGateway interface {
	Gateway

	GetClient(id ID) Client

	GetAll() map[ID]Info

	SetMessageHandler(h MessageHandler)

	AddClient(cs Client)

	// EnqueueMessageToUser delivers to all online devices of uid and reports
	// whether at least one accepted the message.
	EnqueueMessageToUser(uid string, message *messages.GlideMessage) bool
}

// Options configures gateway identity, credential decryption, and message dispatch.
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

// clientShards is the number of client-map shards. Sharding removes the single
// global RWMutex that every EnqueueMessage/lookup contended on (profiling showed
// ~7% of server CPU in EnqueueMessage at high message rates). Must be a power
// of two.
const clientShards = 64

// clientShard holds the clients of a UID hash range. All devices of one user
// land in the same shard, so per-user device iteration needs only one lock.
type clientShard struct {
	mu      sync.RWMutex
	clients map[ID]Client
	// devices maps uid → set of online device parts, maintained alongside
	// clients so delivery can skip nonexistent device lookups.
	devices map[string]map[string]struct{}
}

func (s *clientShard) addDevice(id ID) {
	uid, device := id.UID(), id.Device()
	set := s.devices[uid]
	if set == nil {
		set = map[string]struct{}{}
		s.devices[uid] = set
	}
	set[device] = struct{}{}
}

func (s *clientShard) removeDevice(id ID) {
	uid, device := id.UID(), id.Device()
	if set := s.devices[uid]; set != nil {
		delete(set, device)
		if len(set) == 0 {
			delete(s.devices, uid)
		}
	}
}

// shardIndex hashes the uid with inline FNV-1a (no allocation).
func shardIndex(uid string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(uid); i++ {
		h ^= uint32(uid[i])
		h *= 16777619
	}
	return h & (clientShards - 1)
}

// Impl is the default in-memory gateway. Client registries are sharded by user
// ID so lookups for different users do not contend on one global lock.
type Impl struct {
	id string

	shards [clientShards]clientShard

	// msgHandler client message handler, guarded by handlerMu (separate from
	// the shard locks so notify never serializes with client lookups).
	handlerMu  sync.RWMutex
	msgHandler MessageHandler

	authenticator *Authenticator

	// d holds the injected collaborators used when creating clients.
	d deps
}

// NewServer constructs an in-memory gateway. SecretKey enables authentication;
// an empty key leaves credential authentication disabled.
func NewServer(options *Options) (*Impl, error) {
	if options == nil {
		return nil, errors.New("gate: nil options")
	}
	d := deps{reader: options.Reader, codec: options.Codec, clock: options.Clock}.withDefaults()
	ret := &Impl{
		id: options.ID,
		d:  d,
	}
	for i := range ret.shards {
		ret.shards[i].clients = map[ID]Client{}
		ret.shards[i].devices = map[string]map[string]struct{}{}
	}
	if options.SecretKey != "" {
		ret.authenticator = NewAuthenticator(ret, options.SecretKey)
		ret.authenticator.clock = d.clock
		ret.authenticator.tempID = d.tempID
	}
	return ret, nil
}

func (c *Impl) shardFor(uid string) *clientShard {
	return &c.shards[shardIndex(uid)]
}

// GetClient returns the client with specified id
func (c *Impl) GetClient(id ID) Client {
	s := c.shardFor(id.UID())
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.clients[id]
}

// GetAll returns all clients in the gateway.
func (c *Impl) GetAll() map[ID]Info {
	result := map[ID]Info{}
	for i := range c.shards {
		s := &c.shards[i]
		s.mu.RLock()
		for id, client := range s.clients {
			result[id] = client.GetInfo()
		}
		s.mu.RUnlock()
	}
	return result
}

func (c *Impl) SetMessageHandler(h MessageHandler) {
	c.handlerMu.Lock()
	c.msgHandler = h
	c.handlerMu.Unlock()
}

// notify invokes the message handler outside of any gateway lock, so the handler
// may safely call back into the gateway (EnqueueMessage/GetClient/...) without
// deadlocking on the non-reentrant RWMutex.
func (c *Impl) notify(info *Info, msg *messages.GlideMessage) {
	c.handlerMu.RLock()
	h := c.msgHandler
	c.handlerMu.RUnlock()
	if h != nil {
		h(info, msg)
	}
}

func (c *Impl) UpdateClient(id ID, info *ClientSecrets) error {
	id.SetGateway(c.id)

	s := c.shardFor(id.UID())
	s.mu.RLock()
	cli, ok := s.clients[id]
	s.mu.RUnlock()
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

	s := c.shardFor(id.UID())
	s.mu.Lock()
	old := s.clients[id]
	s.clients[id] = cs
	s.addDevice(id)
	s.mu.Unlock()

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

// SetClientID renames a client and emits the corresponding offline and online
// lifecycle notifications after the registry has been updated.
// It returns ErrClientNotExist if oldID is unknown and ErrClientAlreadyExist if
// newID is already registered.
func (c *Impl) SetClientID(oldID, newID ID) error {
	oldID.SetGateway(c.id)
	newID.SetGateway(c.id)

	sOld := c.shardFor(oldID.UID())
	sNew := c.shardFor(newID.UID())

	var oldInfo, newInfo Info
	var err error
	if sOld == sNew {
		sOld.mu.Lock()
		oldInfo, newInfo, err = c.setClientIDLocked(sOld, sNew, oldID, newID)
		sOld.mu.Unlock()
	} else {
		// Cross-shard rename (e.g. temporary → authenticated uid): lock both
		// shards in a fixed index order to avoid deadlock.
		first, second := sOld, sNew
		if shardIndex(oldID.UID()) > shardIndex(newID.UID()) {
			first, second = second, first
		}
		first.mu.Lock()
		second.mu.Lock()
		oldInfo, newInfo, err = c.setClientIDLocked(sOld, sNew, oldID, newID)
		second.mu.Unlock()
		first.mu.Unlock()
	}
	if err != nil {
		return err
	}
	c.notify(&oldInfo, messages.NewMessage(0, messages.ActionInternalOffline, oldID))
	c.notify(&newInfo, messages.NewMessage(0, messages.ActionInternalOnline, newID))
	return nil
}

// setClientIDLocked performs the rename with both relevant shards write-locked.
// It only mutates state; the caller notifies after unlocking.
func (c *Impl) setClientIDLocked(sOld, sNew *clientShard, oldID, newID ID) (Info, Info, error) {
	var oldInfo, newInfo Info
	cli, ok := sOld.clients[oldID]
	if !ok || cli == nil {
		return oldInfo, newInfo, ErrClientNotExist
	}
	if cliLogged, exist := sNew.clients[newID]; exist && cliLogged != nil {
		return oldInfo, newInfo, ErrClientAlreadyExist
	}
	oldInfo = cli.GetInfo()
	cli.SetID(newID)
	newInfo = cli.GetInfo()
	delete(sOld.clients, oldID)
	sOld.removeDevice(oldID)
	// Insert the new ID before notifying, so there is no window where the client
	// is unreachable under its new ID.
	sNew.clients[newID] = cli
	sNew.addDevice(newID)
	return oldInfo, newInfo, nil
}

// ExitClient removes and closes the client with the given ID.
// It returns ErrClientNotExist if no such client is registered.
func (c *Impl) ExitClient(id ID) error {
	id.SetGateway(c.id)

	s := c.shardFor(id.UID())
	s.mu.Lock()
	cli, ok := s.clients[id]
	if !ok || cli == nil {
		s.mu.Unlock()
		return ErrClientNotExist
	}
	info := cli.GetInfo()
	delete(s.clients, id)
	s.removeDevice(id)
	s.mu.Unlock()

	// Clear the ID before Exit so the client's self-exit does not call back into
	// ExitClient for the same ID.
	cli.SetID("")
	c.notify(&info, messages.NewMessage(0, messages.ActionInternalOffline, id))
	cli.Exit()
	return nil
}

// EnqueueMessage queues msg for the client with the given ID while preserving
// FIFO order in that client's outbound queue.
func (c *Impl) EnqueueMessage(id ID, msg *messages.GlideMessage) error {
	id.SetGateway(c.id)

	s := c.shardFor(id.UID())
	s.mu.RLock()
	cli, ok := s.clients[id]
	s.mu.RUnlock()
	if !ok || cli == nil {
		return ErrClientNotExist
	}
	return cli.EnqueueMessage(msg)
}

// EnqueueMessageToUser delivers msg to every online device of uid using the
// per-shard device registry, skipping nonexistent device lookups entirely.
// It reports whether at least one device accepted the message.
func (c *Impl) EnqueueMessageToUser(uid string, msg *messages.GlideMessage) bool {
	s := c.shardFor(uid)
	s.mu.RLock()
	defer s.mu.RUnlock()
	devices := s.devices[uid]
	if len(devices) == 0 {
		return false
	}
	delivered := false
	for device := range devices {
		cli := s.clients[ID(c.id+idSeparator+uid+idSeparator+device)]
		if cli == nil {
			continue
		}
		// EnqueueMessage is a nonblocking channel send and never re-enters
		// gateway locks, so it is safe under the shard read lock.
		if err := cli.EnqueueMessage(msg); err == nil {
			delivered = true
		}
	}
	return delivered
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
	// A temporary ID identifies the connection until authentication succeeds.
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

	// Start processing inbound messages after the initial hello has been queued.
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

// EnqueueMessageToUser delivers to all online devices of uid; see Impl.
func (w *WebsocketGatewayServer) EnqueueMessageToUser(uid string, message *messages.GlideMessage) bool {
	return w.decorator.EnqueueMessageToUser(uid, message)
}
