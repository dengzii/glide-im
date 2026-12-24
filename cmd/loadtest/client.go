package main

import (
	"context"
	"crypto/rand"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/hash"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var errAckTimeout = errors.New("server ACK timeout")

type clientSpec struct {
	uid        string
	peer       string
	credential string
	ticket     string
}

func createClientSpecs(config config) ([]clientSpec, error) {
	digest := sha512.Sum512([]byte(config.SecretKey))
	specs := make([]clientSpec, 0, config.Users)
	for index := 0; index < config.Users; index++ {
		uid := fmt.Sprintf("%d", config.UIDBase+int64(index))
		peerOffset := index + 1
		if index%2 == 1 {
			peerOffset = index - 1
		}
		peer := fmt.Sprintf("%d", config.UIDBase+int64(peerOffset))
		secretBytes := make([]byte, 16)
		if _, err := rand.Read(secretBytes); err != nil {
			return nil, fmt.Errorf("generate delivery secret: %w", err)
		}
		deliverySecret := hex.EncodeToString(secretBytes)
		credential, err := gate.NewAesGCMCrypto(digest[:]).EncryptCredentials(&gate.ClientAuthCredentials{
			Type:       gate.ClientTypeUser,
			UserID:     uid,
			DeviceID:   "go-loadtest",
			DeviceName: "go-loadtest",
			Secrets: &gate.ClientSecrets{
				MessageDeliverSecret: deliverySecret,
			},
			ConnectionID: uuid.NewString(),
			Timestamp:    time.Now().UnixMilli(),
			ConnectionConfig: &gate.ConnectionConfig{
				AllowMaxHeartbeatLost: 3,
				HeartbeatDuration:     30,
				CloseImmediately:      true,
			},
		})
		if err != nil {
			return nil, fmt.Errorf("generate credential for %s: %w", uid, err)
		}
		targetHash := hash.SHA1(deliverySecret + peer)
		specs = append(specs, clientSpec{
			uid:        uid,
			peer:       peer,
			credential: string(credential),
			ticket:     hash.SHA1(deliverySecret + uid + targetHash),
		})
	}
	return specs, nil
}

type loadGenerator struct {
	config   config
	metrics  *metrics
	trackers sync.Map
	inflight sync.WaitGroup
}

type trackedMessage struct {
	id         string
	sender     string
	target     string
	content    string
	sentAt     time.Time
	ack        chan error
	generator  *loadGenerator
	ackOnce    sync.Once
	recvOnce   sync.Once
	notifyOnce sync.Once
	doneOnce   sync.Once
}

func (t *trackedMessage) finish() {
	t.doneOnce.Do(func() {
		t.generator.trackers.Delete(t.id)
		atomic.AddInt64(&t.generator.metrics.counters.Outstanding, -1)
		t.generator.inflight.Done()
	})
}

type loadClient struct {
	spec       clientSpec
	generator  *loadGenerator
	conn       *websocket.Conn
	heartbeat  time.Duration
	sequence   int64
	writeMu    sync.Mutex
	pendingMu  sync.Mutex
	pending    map[string]*trackedMessage
	receivedMu sync.Mutex
	received   map[string]struct{}
	done       chan struct{}
	closeOnce  sync.Once
	closing    uint32
}

func connectClient(ctx context.Context, generator *loadGenerator, spec clientSpec) (*loadClient, error) {
	started := time.Now()
	atomic.AddUint64(&generator.metrics.counters.ConnectAttempts, 1)
	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = generator.config.DialTimeout
	conn, _, err := dialer.DialContext(ctx, generator.config.URL, nil)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", spec.uid, err)
	}
	// gorilla does not disable Nagle; without TCP_NODELAY, back-to-back small
	// writes (chat + auto ack.request) stall on delayed ACKs (~40ms on Linux).
	if tcp, ok := conn.NetConn().(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	client := &loadClient{
		spec:      spec,
		generator: generator,
		conn:      conn,
		heartbeat: 30 * time.Second,
		sequence:  1,
		pending:   make(map[string]*trackedMessage),
		received:  make(map[string]struct{}),
		done:      make(chan struct{}),
	}
	conn.SetReadLimit(int64(generator.config.MessageSize) + 64*1024)
	success := false
	defer func() {
		if !success {
			_ = conn.Close()
		}
	}()

	hello, err := client.readHandshakeMessage()
	if err != nil {
		return nil, fmt.Errorf("read hello %s: %w", spec.uid, err)
	}
	if hello.GetAction() != messages.ActionHello {
		return nil, fmt.Errorf("read hello %s: got action %s", spec.uid, hello.Action)
	}
	var serverHello messages.ServerHello
	if err := hello.Data.Deserialize(&serverHello); err != nil {
		return nil, fmt.Errorf("decode hello %s: %w", spec.uid, err)
	}
	if serverHello.HeartbeatInterval > 0 {
		client.heartbeat = time.Duration(serverHello.HeartbeatInterval) * time.Second
	}

	auth := messages.NewMessage(1, messages.ActionAuthenticate, &gate.EncryptedCredential{
		Version:    2,
		Credential: spec.credential,
	})
	if err := client.writeMessage(auth); err != nil {
		return nil, fmt.Errorf("write authenticate %s: %w", spec.uid, err)
	}
	for {
		response, err := client.readHandshakeMessage()
		if err != nil {
			return nil, fmt.Errorf("read authenticate %s: %w", spec.uid, err)
		}
		switch response.Action {
		case messages.ActionNotifySuccess:
			if response.Seq == 1 {
				generator.metrics.Connect.observe(time.Since(started))
				atomic.AddUint64(&generator.metrics.counters.ConnectSuccess, 1)
				atomic.AddInt64(&generator.metrics.counters.CurrentConnections, 1)
				success = true
				go client.readLoop()
				go client.heartbeatLoop()
				return client, nil
			}
		case messages.ActionNotifyError:
			return nil, fmt.Errorf("authenticate %s: %s", spec.uid, response.Data.String())
		}
	}
}

func (c *loadClient) readHandshakeMessage() (*messages.GlideMessage, error) {
	if err := c.conn.SetReadDeadline(time.Now().Add(c.generator.config.DialTimeout)); err != nil {
		return nil, err
	}
	_, data, err := c.conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	message := messages.NewEmptyMessage()
	if err := messages.JsonCodec.Decode(data, message); err != nil {
		return nil, err
	}
	return message, nil
}

func (c *loadClient) close() {
	c.closeOnce.Do(func() {
		atomic.StoreUint32(&c.closing, 1)
		close(c.done)
		_ = c.conn.Close()
		atomic.AddInt64(&c.generator.metrics.counters.CurrentConnections, -1)
	})
}

func (c *loadClient) heartbeatLoop() {
	ticker := time.NewTicker(c.heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if err := c.writeMessage(messages.NewMessage(0, messages.ActionHeartbeat, nil)); err != nil {
				if atomic.LoadUint32(&c.closing) == 0 {
					c.generator.metrics.recordError("heartbeat", err)
				}
				c.close()
				return
			}
		case <-c.done:
			return
		}
	}
}

func (c *loadClient) readLoop() {
	defer func() {
		c.failPending(io.EOF)
		c.close()
	}()
	for {
		readTimeout := c.heartbeat * 4
		if readTimeout < time.Minute {
			readTimeout = time.Minute
		}
		_ = c.conn.SetReadDeadline(time.Now().Add(readTimeout))
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			if atomic.LoadUint32(&c.closing) == 0 {
				c.generator.metrics.recordError("read", err)
			}
			return
		}
		message := messages.NewEmptyMessage()
		if err := messages.JsonCodec.Decode(data, message); err != nil {
			atomic.AddUint64(&c.generator.metrics.counters.ProtocolErrors, 1)
			c.generator.metrics.recordError("protocol", err)
			continue
		}
		if err := c.handleMessage(message); err != nil {
			c.generator.metrics.recordError("handle", err)
			return
		}
	}
}

func (c *loadClient) handleMessage(message *messages.GlideMessage) error {
	switch message.Action {
	case messages.ActionAckMessage:
		var ack messages.AckMessage
		if err := message.Data.Deserialize(&ack); err != nil {
			return c.protocolError(err)
		}
		tracked := c.takePending(ack.CliMid)
		if tracked == nil {
			atomic.AddUint64(&c.generator.metrics.counters.UnexpectedAcks, 1)
			return nil
		}
		tracked.ackOnce.Do(func() {
			atomic.AddUint64(&c.generator.metrics.counters.ServerAcks, 1)
			c.generator.metrics.Ack.observe(time.Since(tracked.sentAt))
			c.generator.metrics.observeMID(ack.Mid)
		})
		tracked.ack <- nil
	case messages.ActionChatMessage:
		var chat messages.ChatMessage
		if err := message.Data.Deserialize(&chat); err != nil {
			return c.protocolError(err)
		}
		c.handleChat(&chat)
	case messages.ActionAckNotify:
		var ack messages.AckNotify
		if err := message.Data.Deserialize(&ack); err != nil {
			return c.protocolError(err)
		}
		value, exists := c.generator.trackers.Load(ack.CliMid)
		if !exists {
			atomic.AddUint64(&c.generator.metrics.counters.UnexpectedAcks, 1)
			return nil
		}
		tracked := value.(*trackedMessage)
		tracked.notifyOnce.Do(func() {
			atomic.AddUint64(&c.generator.metrics.counters.Delivered, 1)
			c.generator.metrics.RoundTrip.observe(time.Since(tracked.sentAt))
			tracked.finish()
		})
	case messages.ActionNotifyError, messages.ActionNotifyForbidden:
		c.failPending(fmt.Errorf("%s: %s", message.Action, message.Data.String()))
	case messages.ActionNotifyKickOut:
		return fmt.Errorf("kicked out: %s", message.Data.String())
	case messages.ActionHeartbeat, messages.ActionNotifySuccess:
	default:
		// Unknown actions are ignored for forward protocol compatibility.
	}
	return nil
}

func (c *loadClient) protocolError(err error) error {
	atomic.AddUint64(&c.generator.metrics.counters.ProtocolErrors, 1)
	c.generator.metrics.recordError("protocol", err)
	return nil
}

func (c *loadClient) handleChat(chat *messages.ChatMessage) {
	key := chat.From + "/" + chat.CliMid
	c.receivedMu.Lock()
	_, duplicate := c.received[key]
	if !duplicate {
		c.received[key] = struct{}{}
	}
	c.receivedMu.Unlock()
	if duplicate {
		atomic.AddUint64(&c.generator.metrics.counters.DuplicateMessages, 1)
	} else {
		atomic.AddUint64(&c.generator.metrics.counters.Received, 1)
	}

	validForAck := false
	value, exists := c.generator.trackers.Load(chat.CliMid)
	if !exists {
		atomic.AddUint64(&c.generator.metrics.counters.UnexpectedMessages, 1)
	} else {
		tracked := value.(*trackedMessage)
		if tracked.sender != chat.From || tracked.target != c.spec.uid || tracked.content != chat.Content {
			atomic.AddUint64(&c.generator.metrics.counters.ContentErrors, 1)
		} else {
			validForAck = true
		}
		tracked.recvOnce.Do(func() {
			c.generator.metrics.Delivery.observe(time.Since(tracked.sentAt))
		})
	}

	if c.generator.config.AutoAck && validForAck {
		request := messages.NewMessage(0, messages.ActionAckRequest, &messages.AckRequest{
			CliMid: chat.CliMid,
			Mid:    chat.Mid,
			Seq:    chat.Seq,
			From:   chat.To,
			To:     chat.From,
		})
		if err := c.writeMessage(request); err != nil {
			atomic.AddUint64(&c.generator.metrics.counters.AutoAckErrors, 1)
			c.generator.metrics.recordError("auto_ack", err)
			return
		}
		atomic.AddUint64(&c.generator.metrics.counters.AutoAcks, 1)
	}
}

func (c *loadClient) sendLoop(ctx context.Context) {
	if c.generator.config.Rate == 0 {
		select {
		case <-ctx.Done():
		case <-c.done:
		}
		return
	}
	interval := time.Duration(float64(time.Second) / c.generator.config.Rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	content := strings.Repeat("x", c.generator.config.MessageSize)
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.done:
			return
		case <-ticker.C:
			if err := c.sendMessage(ctx, content); err != nil {
				if errors.Is(err, context.Canceled) && ctx.Err() != nil {
					atomic.AddUint64(&c.generator.metrics.counters.SendCanceled, 1)
					return
				}
				atomic.AddUint64(&c.generator.metrics.counters.SendErrors, 1)
				if errors.Is(err, errAckTimeout) {
					atomic.AddUint64(&c.generator.metrics.counters.AckTimeouts, 1)
					c.generator.metrics.recordError("ack_timeout", err)
				} else {
					c.generator.metrics.recordError("send", err)
				}
			}
		}
	}
}

func (c *loadClient) sendMessage(ctx context.Context, content string) error {
	c.sequence++
	id := uuid.NewString()
	tracked := &trackedMessage{
		id:        id,
		sender:    c.spec.uid,
		target:    c.spec.peer,
		content:   content,
		sentAt:    time.Now(),
		ack:       make(chan error, 1),
		generator: c.generator,
	}
	c.generator.trackers.Store(id, tracked)
	c.generator.inflight.Add(1)
	atomic.AddInt64(&c.generator.metrics.counters.Outstanding, 1)
	atomic.AddUint64(&c.generator.metrics.counters.SendAttempts, 1)

	c.pendingMu.Lock()
	c.pending[id] = tracked
	c.pendingMu.Unlock()
	message := messages.NewMessage(c.sequence, messages.ActionChatMessage, &messages.ChatMessage{
		CliMid:  id,
		Type:    1,
		Content: content,
	})
	message.To = c.spec.peer
	message.Ticket = c.spec.ticket
	if err := c.writeMessage(message); err != nil {
		c.takePending(id)
		tracked.finish()
		return err
	}
	atomic.AddUint64(&c.generator.metrics.counters.SendSuccess, 1)

	timer := time.NewTimer(c.generator.config.AckTimeout)
	defer timer.Stop()
	select {
	case err := <-tracked.ack:
		if err != nil {
			tracked.finish()
			return err
		}
		return nil
	case <-timer.C:
		c.takePending(id)
		tracked.finish()
		return errAckTimeout
	case <-c.done:
		c.takePending(id)
		tracked.finish()
		return io.EOF
	case <-ctx.Done():
		// The message is already on the wire. Keep it pending so the drain phase
		// can still observe its ACK and delivery instead of discarding its result.
		return ctx.Err()
	}
}

func (c *loadClient) takePending(id string) *trackedMessage {
	c.pendingMu.Lock()
	defer c.pendingMu.Unlock()
	tracked := c.pending[id]
	delete(c.pending, id)
	return tracked
}

func (c *loadClient) failPending(err error) {
	c.pendingMu.Lock()
	pending := make([]*trackedMessage, 0, len(c.pending))
	for id, tracked := range c.pending {
		delete(c.pending, id)
		pending = append(pending, tracked)
	}
	c.pendingMu.Unlock()
	for _, tracked := range pending {
		select {
		case tracked.ack <- err:
		default:
		}
	}
}

func (c *loadClient) writeMessage(message *messages.GlideMessage) error {
	data, err := messages.JsonCodec.Encode(message)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := c.conn.SetWriteDeadline(time.Now().Add(c.generator.config.DialTimeout)); err != nil {
		return err
	}
	return c.conn.WriteMessage(websocket.TextMessage, data)
}
