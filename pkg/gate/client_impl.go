package gate

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/glide-im/glide/pkg/conn"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/metrics"
)

const (
	defaultServerHeartbeatDuration = time.Second * 30
	defaultHeartbeatDuration       = time.Second * 20
	defaultHeartbeatLostLimit      = 3
	defaultCloseImmediately        = false

	// messageQueueSize is the per-client outbound buffer. When it is full,
	// EnqueueMessage returns ErrQueueFull instead of silently dropping.
	messageQueueSize = 100
)

// UserClient lifecycle states.
//
//	stateInit ──Run()──> stateRunning ──Exit()──> stateClosed
//
// Run and Exit are each effective exactly once (guarded by CAS). Channels are
// created once in the constructor and never recreated, so messages enqueued
// before Run are not lost and a second Run cannot spawn duplicate loops.
const (
	stateInit int32 = iota
	stateRunning
	stateClosed
)

// ClientConfig controls heartbeat checks, server heartbeats, and shutdown behavior.
type ClientConfig struct {

	// ClientHeartbeatDuration is the interval between client heartbeat checks.
	// Any successfully read message resets the consecutive lost-heartbeat count.
	ClientHeartbeatDuration time.Duration

	// ServerHeartbeatDuration is the interval at which the server sends heartbeats.
	ServerHeartbeatDuration time.Duration

	// HeartbeatLostLimit is the max lost heartbeat count before exit.
	HeartbeatLostLimit int

	// CloseImmediately true means on exit discard all queued messages and close
	// the connection immediately; otherwise the write loop drains the queue
	// before closing.
	CloseImmediately bool
}

type MessageInterceptor = func(dc DefaultClient, msg *messages.GlideMessage) bool

type DefaultClient interface {
	Client

	SetCredentials(credentials *ClientAuthCredentials)

	GetCredentials() *ClientAuthCredentials

	AddMessageInterceptor(interceptor MessageInterceptor)
}

var _ DefaultClient = (*UserClient)(nil)

// UserClient owns one network connection and its ordered outbound queue.
//
// Concurrency model:
//   - info, credentials, config and msgHandler are guarded by mu. Objects stored
//     behind credentials/config are immutable once published (copy-on-write).
//   - hbC and hbS are owned exclusively by runWrite and come from the injected Clock.
//   - messages is never closed; shutdown is signalled via done/closeReadCh/
//     closeWriteCh, so EnqueueMessage never sends on a closed channel.
//   - All connection writes happen on the runWrite goroutine only.
type UserClient struct {

	// conn is the real connection
	conn conn.Connection

	// state is the client lifecycle state (atomic)
	state int32

	// queuedMessage message count in the messages channel (atomic)
	queuedMessage int64
	// messages is the buffered channel for message to push to client.
	messages chan *messages.GlideMessage

	// closeReadCh is closed during shutdown; closing the underlying connection
	// unblocks runRead from pending I/O.
	closeReadCh chan struct{}
	// closeWriteCh signals runWrite to stop (draining first unless CloseImmediately)
	closeWriteCh chan struct{}
	// done is closed when the client is fully closed; EnqueueMessage rejects after it.
	done chan struct{}

	closeWriteOnce sync.Once
	closeReadOnce  sync.Once
	closeOnce      sync.Once

	// hbC is the client-heartbeat timer (owned by runWrite)
	hbC Timer
	// hbS is the server-heartbeat timer (owned by runWrite)
	hbS Timer
	// hbLost is the count of consecutive lost heartbeats (atomic)
	hbLost int32

	// info is the client info, guarded by mu
	info *Info

	mu          sync.Mutex
	credentials *ClientAuthCredentials
	// msgHandler client message handler, guarded by mu
	msgHandler MessageHandler
	// config is the client config, guarded by mu (copy-on-write)
	config *ClientConfig

	// mgr the client manager which manages this client, guarded by mu
	mgr Gateway

	// d holds the injected collaborators (reader/codec/clock).
	d deps

	// Delivery-ticket cache for the per-message ticket check, guarded by
	// ticketMu. Lives and dies with the connection; a secret rotation
	// invalidates it through the secret comparison.
	ticketMu     sync.Mutex
	ticketTo     string
	ticketSecret string
	ticketVal    string
}

func defaultClientConfig() *ClientConfig {
	return &ClientConfig{
		ClientHeartbeatDuration: defaultHeartbeatDuration,
		ServerHeartbeatDuration: defaultServerHeartbeatDuration,
		HeartbeatLostLimit:      defaultHeartbeatLostLimit,
		CloseImmediately:        defaultCloseImmediately,
	}
}

// sanitizeConfig returns a copy of cfg with non-positive values replaced by
// defaults, so a zero/negative heartbeat duration can never create an
// immediately-firing (or panicking) timer.
func sanitizeConfig(cfg *ClientConfig) *ClientConfig {
	c := *cfg
	if c.ClientHeartbeatDuration <= 0 {
		c.ClientHeartbeatDuration = defaultHeartbeatDuration
	}
	if c.ServerHeartbeatDuration <= 0 {
		c.ServerHeartbeatDuration = defaultServerHeartbeatDuration
	}
	if c.HeartbeatLostLimit <= 0 {
		c.HeartbeatLostLimit = defaultHeartbeatLostLimit
	}
	return &c
}

// NewClientWithConfig creates a client with production collaborators.
func NewClientWithConfig(conn conn.Connection, mgr Gateway, handler MessageHandler, config *ClientConfig) DefaultClient {
	return newClientWithDeps(conn, mgr, handler, config, defaultDeps())
}

// newClientWithDeps is the internal constructor allowing dependency injection
// (used by the gateway and by tests).
func newClientWithDeps(conn conn.Connection, mgr Gateway, handler MessageHandler, config *ClientConfig, d deps) DefaultClient {
	if config == nil {
		config = defaultClientConfig()
	}
	config = sanitizeConfig(config)

	ret := &UserClient{
		conn:         conn,
		messages:     make(chan *messages.GlideMessage, messageQueueSize),
		closeReadCh:  make(chan struct{}),
		closeWriteCh: make(chan struct{}),
		done:         make(chan struct{}),
		info: &Info{
			ConnectionAt: time.Now().UnixMilli(),
			CliAddr:      conn.GetConnInfo().Addr,
		},
		mgr:        mgr,
		msgHandler: handler,
		config:     config,
		d:          d.withDefaults(),
	}
	return ret
}

func NewClient(conn conn.Connection, mgr Gateway, handler MessageHandler) DefaultClient {
	return NewClientWithConfig(conn, mgr, handler, nil)
}

func (c *UserClient) SetCredentials(credentials *ClientAuthCredentials) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.credentials = credentials
	c.info.ConnectionId = credentials.ConnectionID
	if credentials.ConnectionConfig != nil {
		// copy-on-write: publish a new config instead of mutating the shared one.
		nc := *c.config
		if credentials.ConnectionConfig.AllowMaxHeartbeatLost > 0 {
			nc.HeartbeatLostLimit = credentials.ConnectionConfig.AllowMaxHeartbeatLost
		}
		nc.CloseImmediately = credentials.ConnectionConfig.CloseImmediately
		if credentials.ConnectionConfig.HeartbeatDuration > 0 {
			nc.ClientHeartbeatDuration = time.Duration(credentials.ConnectionConfig.HeartbeatDuration) * time.Second
		}
		c.config = &nc
	}
}

func (c *UserClient) GetCredentials() *ClientAuthCredentials {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.credentials
}

func (c *UserClient) getConfig() *ClientConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.config
}

func (c *UserClient) AddMessageInterceptor(interceptor MessageInterceptor) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h := c.msgHandler
	c.msgHandler = func(cliInfo *Info, msg *messages.GlideMessage) {
		if interceptor(c, msg) {
			return
		}
		if h != nil {
			h(cliInfo, msg)
		}
	}
}

func (c *UserClient) GetInfo() Info {
	c.mu.Lock()
	defer c.mu.Unlock()
	return *c.info
}

// SetID set client id.
func (c *UserClient) SetID(id ID) {
	c.mu.Lock()
	c.info.ID = id
	c.mu.Unlock()
}

// IsRunning return true if client is running
func (c *UserClient) IsRunning() bool {
	return atomic.LoadInt32(&c.state) == stateRunning
}

// EnqueueMessage enqueue message to client message queue.
// It returns ErrClientClosed if the client is closed, and ErrQueueFull if the
// outbound buffer is full (the message is NOT silently dropped).
func (c *UserClient) EnqueueMessage(msg *messages.GlideMessage) error {
	if atomic.LoadInt32(&c.state) == stateClosed {
		metrics.OutboundQueueClosed()
		return ErrClientClosed
	}
	// Fast-path reject if already fully closed.
	select {
	case <-c.done:
		metrics.OutboundQueueClosed()
		return ErrClientClosed
	default:
	}
	select {
	case c.messages <- msg:
		atomic.AddInt64(&c.queuedMessage, 1)
		metrics.OutboundEnqueued()
		return nil
	case <-c.done:
		metrics.OutboundQueueClosed()
		return ErrClientClosed
	default:
		metrics.OutboundQueueFull()
		return ErrQueueFull
	}
}

// runRead reads and dispatches messages inline on this goroutine. The previous
// design pumped reads through a per-connection reader goroutine and a channel,
// costing two extra goroutine wakeups per message (~8% of server CPU in
// selectgo at high rates). Blocking reads are unblocked by conn.Close on exit;
// the client-heartbeat timer is handled by runWrite.
func (c *UserClient) runRead() {
	defer func() {
		if r := recover(); r != nil {
			logger.E("read message panic: %v", r)
			c.Exit()
		}
	}()

	var closeReason string
	for {
		m, err := c.d.reader.Read(c.conn)
		if err != nil {
			if messages.IsDecodeError(err) {
				metrics.WebSocketError("read", "decode")
				_ = c.EnqueueMessage(messages.NewMessage(0, messages.ActionNotifyError, err.Error()))
				continue
			}
			metrics.WebSocketError("read", "io")
			closeReason = err.Error()
			c.Exit()
			goto STOP
		}
		metrics.MessageRead(m.Action)
		info := c.GetInfo()
		if info.ID == "" {
			closeReason = "client not logged"
			c.Exit()
			goto STOP
		}
		atomic.StoreInt32(&c.hbLost, 0)

		if m.GetAction() == messages.ActionHello {
			c.handleHello(m)
		} else {
			c.mu.Lock()
			h := c.msgHandler
			c.mu.Unlock()
			if h != nil {
				h(&info, m)
			}
		}
	}
STOP:
	logger.I("read exit, reason=%s", closeReason)
}

// runWrite message to client. It is the ONLY goroutine writing to the connection.
func (c *UserClient) runWrite() {
	defer func() {
		if r := recover(); r != nil {
			logger.E("write message panic: %v", r)
			c.Exit()
		}
	}()

	var closeReason string
	for {
		select {
		case <-c.closeWriteCh:
			if c.getConfig().CloseImmediately {
				if closeReason == "" {
					closeReason = "closed initiative"
				}
				goto STOP
			}
			// Graceful close: drain the remaining queued messages on this same
			// goroutine (no concurrent writer), then stop.
			for {
				select {
				case m := <-c.messages:
					if m == nil {
						goto STOP
					}
					if err := c.write2Conn(m); err != nil {
						closeReason = "write error during drain: " + err.Error()
						goto STOP
					}
				default:
					if closeReason == "" {
						closeReason = "closed initiative"
					}
					goto STOP
				}
			}
		case <-c.hbS.C():
			if !c.IsRunning() {
				closeReason = "client not running"
				goto STOP
			}
			_ = c.EnqueueMessage(messages.NewMessage(0, messages.ActionHeartbeat, nil))
			resetTimer(c.hbS, c.getConfig().ServerHeartbeatDuration)
		case <-c.hbC.C():
			// Client-heartbeat loss detection lives here (not in runRead) so
			// the read path can block on reads without a select, and both
			// timers have a single owner.
			if !c.IsRunning() {
				goto STOP
			}
			cfg := c.getConfig()
			lost := atomic.AddInt32(&c.hbLost, 1)
			if int(lost) > cfg.HeartbeatLostLimit {
				metrics.HeartbeatTimeout()
				closeReason = "heartbeat lost"
				c.Exit()
				goto STOP
			}
			resetTimer(c.hbC, cfg.ClientHeartbeatDuration)
			_ = c.EnqueueMessage(messages.NewMessage(0, messages.ActionHeartbeat, nil))
		case m := <-c.messages:
			if m == nil {
				closeReason = "message is nil"
				c.Exit()
				goto STOP
			}
			sawNil, err := c.writeBatch(m)
			if err != nil {
				closeReason = "write error: " + err.Error()
				c.Exit()
				goto STOP
			}
			if sawNil {
				closeReason = "message is nil"
				c.Exit()
				goto STOP
			}
			resetTimer(c.hbS, c.getConfig().ServerHeartbeatDuration)
		}
	}
STOP:
	if c.hbS != nil {
		c.hbS.Stop()
	}
	if c.hbC != nil {
		c.hbC.Stop()
	}
	c.close()
	logger.D("write exit, addr=%s, reason:%s", c.GetInfo().CliAddr, closeReason)
}

// writeBatch writes first plus any messages already queued (nonblocking drain,
// capped) in as few writes as possible. Coalescing only takes what is already
// queued, so it adds no latency. It reports whether a nil sentinel was drained
// (the caller must exit) and any write error.
func (c *UserClient) writeBatch(first *messages.GlideMessage) (bool, error) {
	const maxBatch = 32
	var batch [maxBatch]*messages.GlideMessage
	batch[0] = first
	n := 1
	sawNil := false
	for n < maxBatch {
		select {
		case m := <-c.messages:
			if m == nil {
				sawNil = true
			} else {
				batch[n] = m
				n++
			}
		default:
			goto WRITE
		}
		if sawNil {
			break
		}
	}
WRITE:
	var payloads [maxBatch][]byte
	var actions [maxBatch]string
	count := 0
	for _, m := range batch[:n] {
		atomic.AddInt64(&c.queuedMessage, -1)
		metrics.OutboundDequeued()
		b, err := c.d.codec.Encode(m)
		if err != nil {
			metrics.WebSocketError("write", "encode")
			logger.E("serialize output message: %v", err)
			continue
		}
		payloads[count] = b
		actions[count] = m.Action
		count++
	}
	if count > 0 {
		var err error
		if bw, ok := c.conn.(interface{ WriteBatch([][]byte) error }); ok && count > 1 {
			err = bw.WriteBatch(payloads[:count])
		} else {
			for _, p := range payloads[:count] {
				if err = c.conn.Write(p); err != nil {
					break
				}
			}
		}
		if err != nil {
			metrics.WebSocketError("write", "io")
			logger.D("runWrite error: %s", err.Error())
			return sawNil, err
		}
		for _, action := range actions[:count] {
			metrics.MessageWritten(action)
		}
	}
	return sawNil, nil
}

// Exit client. It closes read immediately; for graceful close the write side
// drains the queued messages before closing the connection, for CloseImmediately
// the connection is closed right away and queued messages are discarded.
func (c *UserClient) Exit() {
	if !atomic.CompareAndSwapInt32(&c.state, stateRunning, stateClosed) {
		return
	}

	id := c.GetInfo().ID
	// exit by client self, remove client from manager
	c.mu.Lock()
	mgr := c.mgr
	c.mgr = nil
	c.mu.Unlock()
	if mgr != nil && id != "" {
		_ = mgr.ExitClient(id)
	}
	c.SetID("")
	c.stopReadWrite()

	if c.getConfig().CloseImmediately {
		// dropping all message in queue and close connection immediately
		c.close()
	}
	// otherwise runWrite drains the queue and calls close() when done.
}

// Run starts the client read/write loops. It is single-use: calling it more than
// once (or after Exit) is a no-op. It does not block.
func (c *UserClient) Run() {
	if !atomic.CompareAndSwapInt32(&c.state, stateInit, stateRunning) {
		return
	}
	logger.I("new client running addr:%s id:%s", c.conn.GetConnInfo().Addr, c.GetInfo().ID)
	metrics.ConnectionOpened()

	cfg := c.getConfig()
	c.hbC = c.d.clock.NewTimer(cfg.ClientHeartbeatDuration)
	c.hbS = c.d.clock.NewTimer(cfg.ServerHeartbeatDuration)
	atomic.StoreInt32(&c.hbLost, 0)

	go c.runRead()
	go c.runWrite()
}

func (c *UserClient) isClosed() bool {
	return atomic.LoadInt32(&c.state) == stateClosed
}

// close closes done and the underlying connection exactly once. The messages
// channel is intentionally never closed, so EnqueueMessage can never panic.
func (c *UserClient) close() {
	c.closeOnce.Do(func() {
		close(c.done)
		if atomic.LoadInt32(&c.state) != stateInit {
			metrics.ConnectionClosed(c.GetCredentials() != nil)
		}
		discarded := len(c.messages)
		if discarded > 0 {
			atomic.AddInt64(&c.queuedMessage, -int64(discarded))
			metrics.OutboundDiscarded(discarded)
		}
		_ = c.conn.Close()
	})
}

// write2Conn writes a message to the connection. It returns the write error (if
// any) so the caller can decide to exit; encoding errors drop the message but are
// not treated as connection failures.
func (c *UserClient) write2Conn(m *messages.GlideMessage) error {
	atomic.AddInt64(&c.queuedMessage, -1)
	metrics.OutboundDequeued()
	b, err := c.d.codec.Encode(m)
	if err != nil {
		metrics.WebSocketError("write", "encode")
		logger.E("serialize output message: %v", err)
		return nil
	}
	err = c.conn.Write(b)
	if err != nil {
		metrics.WebSocketError("write", "io")
		logger.D("runWrite error: %s", err.Error())
		return err
	}
	metrics.MessageWritten(m.Action)
	return nil
}

func (c *UserClient) stopReadWrite() {
	c.closeWriteOnce.Do(func() {
		close(c.closeWriteCh)
	})
	c.closeReadOnce.Do(func() {
		close(c.closeReadCh)
	})
}

func (c *UserClient) handleHello(m *messages.GlideMessage) {
	hello := messages.Hello{}
	err := m.Data.Deserialize(&hello)
	if err != nil {
		_ = c.EnqueueMessage(messages.NewMessage(0, messages.ActionNotifyError, "invalid hello message"))
		return
	}
	c.mu.Lock()
	c.info.Version = hello.ClientVersion
	c.mu.Unlock()
}
