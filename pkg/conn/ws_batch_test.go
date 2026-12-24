package conn

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// WriteBatch concatenates self-delimiting text frames into one write; a real
// gorilla client must read them back as separate messages, including payloads
// that exercise the 16-bit and 64-bit length encodings.
func TestWsConnectionWriteBatchRoundTrip(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	payloads := [][]byte{
		[]byte(`{"seq":1}`),
		[]byte(strings.Repeat("a", 300)),   // 16-bit length
		[]byte(strings.Repeat("b", 70000)), // 64-bit length
		[]byte(`{"seq":4}`),
	}
	done := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			done <- err
			return
		}
		defer raw.Close()
		wc := NewWsConnection(raw, nil)
		done <- wc.WriteBatch(payloads)
	}))
	defer server.Close()

	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for i, want := range payloads {
		_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
		mt, got, err := client.ReadMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if mt != websocket.TextMessage {
			t.Fatalf("message %d: type %d", i, mt)
		}
		if string(got) != string(want) {
			t.Fatalf("message %d: content mismatch (len %d vs %d)", i, len(got), len(want))
		}
	}
}

// WS pings are swallowed (app-level heartbeats keep connections alive); no
// pong is written, and the connection stays usable for data.
func TestWsConnectionPingSwallowed(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		wc := NewWsConnection(raw, nil)
		// Drive the read path so the ping handler runs, then send data.
		go func() {
			for {
				if _, err := wc.Read(); err != nil {
					return
				}
			}
		}()
		_ = wc.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	pongs := make(chan struct{}, 1)
	client.SetPongHandler(func(string) error {
		pongs <- struct{}{}
		return nil
	})

	if err := client.WriteControl(websocket.PingMessage, []byte("x"), time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, got, err := client.ReadMessage()
	if err != nil || string(got) != `{"ok":true}` {
		t.Fatalf("data after ping: %v %q", err, got)
	}
	select {
	case <-pongs:
		t.Fatal("server replied to WS ping with a pong; write batching requires no concurrent control writes")
	case <-time.After(300 * time.Millisecond):
	}
}
