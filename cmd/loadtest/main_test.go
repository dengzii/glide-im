package main

import (
	"context"
	"crypto/sha512"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/gorilla/websocket"
)

func TestLatencyHistogram(t *testing.T) {
	histogram := newLatencyHistogram()
	for _, value := range []time.Duration{
		time.Millisecond,
		2 * time.Millisecond,
		10 * time.Millisecond,
		100 * time.Millisecond,
	} {
		histogram.observe(value)
	}
	result := histogram.snapshot()
	if result.Count != 4 {
		t.Fatalf("count = %d, want 4", result.Count)
	}
	if result.P50MS != 2 || result.P95MS != 100 || result.P99MS != 100 {
		t.Fatalf("unexpected percentiles: %+v", result)
	}
	if result.MeanMS != 28.25 {
		t.Fatalf("mean = %f, want 28.25", result.MeanMS)
	}
}

func TestCredentialGeneration(t *testing.T) {
	config := config{SecretKey: "test-secret", Users: 2, UIDBase: 900000}
	specs, err := createClientSpecs(config)
	if err != nil {
		t.Fatal(err)
	}
	if len(specs) != 2 || specs[0].uid != "900000" || specs[0].peer != "900001" {
		t.Fatalf("unexpected specs: %+v", specs)
	}
	digest := sha512.Sum512([]byte(config.SecretKey))
	credentials, err := gate.NewAesGCMCrypto(digest[:]).DecryptCredentials([]byte(specs[0].credential))
	if err != nil {
		t.Fatal(err)
	}
	if credentials.UserID != specs[0].uid || credentials.Secrets == nil {
		t.Fatalf("unexpected credentials: %+v", credentials)
	}
}

func TestExecuteTwoWayMessaging(t *testing.T) {
	const secretKey = "loadtest-integration-secret"
	server := newLoadTestServer(t, secretKey)
	httpServer := httptest.NewServer(http.HandlerFunc(server.serve))
	defer httpServer.Close()

	config := config{
		URL:                "ws" + strings.TrimPrefix(httpServer.URL, "http"),
		SecretKey:          secretKey,
		Users:              2,
		UIDBase:            900000,
		Rate:               20,
		Duration:           250 * time.Millisecond,
		ConnectConcurrency: 2,
		DialTimeout:        time.Second,
		AckTimeout:         time.Second,
		DrainTimeout:       2 * time.Second,
		MessageSize:        32,
		AutoAck:            true,
		MaxErrorSamples:    10,
	}
	result, err := execute(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	counters := result.Counters
	if counters.SendSuccess == 0 {
		t.Fatal("no messages sent")
	}
	if counters.ServerAcks != counters.SendSuccess ||
		counters.Received != counters.SendSuccess ||
		counters.Delivered != counters.SendSuccess {
		t.Fatalf("message pipeline mismatch: %+v", counters)
	}
	if counters.SendErrors != 0 || counters.Outstanding != 0 ||
		counters.ContentErrors != 0 || counters.DuplicateMessages != 0 {
		t.Fatalf("unexpected errors: %+v; samples=%v", counters, result.ErrorSamples)
	}
	if counters.CurrentConnections != 0 {
		t.Fatalf("connections not closed: %d", counters.CurrentConnections)
	}
}

func TestConnectRampHonorsDeadline(t *testing.T) {
	const secretKey = "ramp-test-secret"
	server := newLoadTestServer(t, secretKey)
	httpServer := httptest.NewServer(http.HandlerFunc(server.serve))
	defer httpServer.Close()

	config := config{
		URL:                "ws" + strings.TrimPrefix(httpServer.URL, "http"),
		SecretKey:          secretKey,
		Users:              20,
		UIDBase:            900000,
		ConnectRamp:        600 * time.Millisecond,
		ConnectConcurrency: 4,
		DialTimeout:        2 * time.Second,
		MessageSize:        32,
	}
	generator := &loadGenerator{config: config, metrics: newMetrics(10)}
	specs, err := createClientSpecs(config)
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	clients := connectAll(context.Background(), generator, specs)
	elapsed := time.Since(started)
	for _, client := range clients {
		if client == nil {
			t.Fatal("client failed to connect")
		}
		client.close()
	}
	// With per-job full-delay sleeps the ramp grows quadratically and this
	// configuration needs >=1.2s; honoring absolute deadlines keeps it near
	// ConnectRamp.
	if elapsed > 1100*time.Millisecond {
		t.Fatalf("connect ramp took %s, want close to %s", elapsed, config.ConnectRamp)
	}
}

type loadTestServer struct {
	t         *testing.T
	secretKey string
	upgrader  websocket.Upgrader
	mu        sync.RWMutex
	clients   map[string]*loadTestServerConn
	nextMID   int64
}

func newLoadTestServer(t *testing.T, secretKey string) *loadTestServer {
	return &loadTestServer{
		t:         t,
		secretKey: secretKey,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(*http.Request) bool { return true },
		},
		clients: make(map[string]*loadTestServerConn),
	}
}

type loadTestServerConn struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
}

func (c *loadTestServerConn) write(message *messages.GlideMessage) error {
	data, err := messages.JsonCodec.Encode(message)
	if err != nil {
		return err
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.WriteMessage(websocket.TextMessage, data)
}

func (s *loadTestServer) serve(writer http.ResponseWriter, request *http.Request) {
	conn, err := s.upgrader.Upgrade(writer, request, nil)
	if err != nil {
		s.t.Errorf("upgrade: %v", err)
		return
	}
	client := &loadTestServerConn{conn: conn}
	defer conn.Close()
	if err := client.write(messages.NewMessage(0, messages.ActionHello, &messages.ServerHello{
		TempID:            "tmp@loadtest",
		HeartbeatInterval: 60,
	})); err != nil {
		return
	}
	message, err := readLoadTestMessage(conn)
	if err != nil || message.GetAction() != messages.ActionAuthenticate {
		return
	}
	var auth gate.EncryptedCredential
	if err := message.Data.Deserialize(&auth); err != nil {
		return
	}
	digest := sha512.Sum512([]byte(s.secretKey))
	credentials, err := gate.NewAesGCMCrypto(digest[:]).DecryptCredentials([]byte(auth.Credential))
	if err != nil {
		return
	}
	uid := credentials.UserID
	s.mu.Lock()
	s.clients[uid] = client
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.clients, uid)
		s.mu.Unlock()
	}()
	if err := client.write(messages.NewMessage(message.Seq, messages.ActionNotifySuccess, nil)); err != nil {
		return
	}

	for {
		message, err := readLoadTestMessage(conn)
		if err != nil {
			return
		}
		switch message.GetAction() {
		case messages.ActionChatMessage:
			var chat messages.ChatMessage
			if err := message.Data.Deserialize(&chat); err != nil {
				return
			}
			chat.From = uid
			chat.To = message.To
			chat.Mid = atomic.AddInt64(&s.nextMID, 1)
			chat.Seq = chat.Mid
			if err := client.write(messages.NewMessage(0, messages.ActionAckMessage, &messages.AckMessage{
				CliMid: chat.CliMid,
				Mid:    chat.Mid,
				Seq:    chat.Seq,
				From:   chat.To,
			})); err != nil {
				return
			}
			s.mu.RLock()
			receiver := s.clients[chat.To]
			s.mu.RUnlock()
			if receiver == nil {
				return
			}
			if err := receiver.write(messages.NewMessage(0, messages.ActionChatMessage, &chat)); err != nil {
				return
			}
		case messages.ActionAckRequest:
			var ack messages.AckRequest
			if err := message.Data.Deserialize(&ack); err != nil {
				return
			}
			s.mu.RLock()
			sender := s.clients[ack.To]
			s.mu.RUnlock()
			if sender == nil {
				return
			}
			if err := sender.write(messages.NewMessage(0, messages.ActionAckNotify, &messages.AckNotify{
				CliMid: ack.CliMid,
				Mid:    ack.Mid,
				Seq:    ack.Seq,
				From:   ack.From,
			})); err != nil {
				return
			}
		}
	}
}

func readLoadTestMessage(conn *websocket.Conn) (*messages.GlideMessage, error) {
	_, data, err := conn.ReadMessage()
	if err != nil {
		return nil, err
	}
	message := messages.NewEmptyMessage()
	if err := messages.JsonCodec.Decode(data, message); err != nil {
		return nil, err
	}
	return message, nil
}
