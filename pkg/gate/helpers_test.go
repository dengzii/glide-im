package gate

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/conn"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

// ----------------------------------------------------------------------------
// Fake clock: deterministic time for heartbeat / expiry tests.
// ----------------------------------------------------------------------------

type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Unix(1_700_000_000, 0)}
}

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) NewTimer(d time.Duration) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := &fakeTimer{clock: f, deadline: f.now.Add(d), c: make(chan time.Time, 1)}
	f.timers = append(f.timers, t)
	return t
}

// Advance moves fake time forward by d and fires every due, active timer.
func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
	for _, t := range f.timers {
		if !t.stopped && !t.fired && !f.now.Before(t.deadline) {
			t.fired = true
			select {
			case t.c <- f.now:
			default:
			}
		}
	}
}

type fakeTimer struct {
	clock    *fakeClock
	deadline time.Time
	c        chan time.Time
	stopped  bool
	fired    bool
}

func (t *fakeTimer) C() <-chan time.Time { return t.c }

func (t *fakeTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	active := !t.stopped && !t.fired
	t.stopped = true
	return active
}

func (t *fakeTimer) Reset(d time.Duration) bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	t.stopped = false
	t.fired = false
	t.deadline = t.clock.now.Add(d)
	return true
}

// ----------------------------------------------------------------------------
// Controllable connection.
// ----------------------------------------------------------------------------

type readResult struct {
	data []byte
	err  error
}

type testConn struct {
	reads     chan readResult
	mu        sync.Mutex
	writes    [][]byte
	writeErr  error
	closed    chan struct{}
	closeOnce sync.Once

	// writeBlock, when non-nil, makes Write block until it is closed. Used to
	// deterministically accumulate queued messages before an immediate exit.
	writeBlock    chan struct{}
	writeAttempts int64
}

func newTestConn() *testConn {
	return &testConn{
		reads:  make(chan readResult, 64),
		closed: make(chan struct{}),
	}
}

func (c *testConn) Read() ([]byte, error) {
	select {
	case r := <-c.reads:
		return r.data, r.err
	case <-c.closed:
		return nil, conn.ErrClosed
	}
}

func (c *testConn) Write(data []byte) error {
	atomic.AddInt64(&c.writeAttempts, 1)
	if c.writeBlock != nil {
		<-c.writeBlock
	}
	if c.isClosed() {
		return conn.ErrClosed
	}
	c.mu.Lock()
	if c.writeErr != nil {
		err := c.writeErr
		c.mu.Unlock()
		return err
	}
	c.writes = append(c.writes, append([]byte(nil), data...))
	c.mu.Unlock()
	return nil
}

func (c *testConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

func (c *testConn) GetConnInfo() *conn.ConnectionInfo {
	return &conn.ConnectionInfo{Ip: "127.0.0.1", Port: 1, Addr: "127.0.0.1:1"}
}

// feedRaw injects inbound bytes (or a read error).
func (c *testConn) feedRaw(data []byte, err error) {
	c.reads <- readResult{data: data, err: err}
}

// feedMessage injects an inbound message encoded as JSON.
func (c *testConn) feedMessage(m *messages.GlideMessage) {
	b, err := messages.JsonCodec.Encode(m)
	if err != nil {
		panic(err)
	}
	c.feedRaw(b, nil)
}

func (c *testConn) setWriteErr(err error) {
	c.mu.Lock()
	c.writeErr = err
	c.mu.Unlock()
}

func (c *testConn) written() [][]byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([][]byte(nil), c.writes...)
}

// writtenActions decodes recorded outbound messages and returns their actions.
func (c *testConn) writtenActions() []string {
	var out []string
	for _, b := range c.written() {
		m := messages.NewEmptyMessage()
		if err := messages.JsonCodec.Decode(b, m); err == nil {
			out = append(out, m.Action)
		}
	}
	return out
}

func (c *testConn) isClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// ----------------------------------------------------------------------------
// Notification recorder (gateway message handler).
// ----------------------------------------------------------------------------

type notifRecorder struct {
	mu     sync.Mutex
	events []*messages.GlideMessage
}

func (r *notifRecorder) handler() MessageHandler {
	return func(_ *Info, m *messages.GlideMessage) {
		r.mu.Lock()
		r.events = append(r.events, m)
		r.mu.Unlock()
	}
}

func (r *notifRecorder) actions() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, m := range r.events {
		out = append(out, m.Action)
	}
	return out
}

// ----------------------------------------------------------------------------
// Builders / helpers.
// ----------------------------------------------------------------------------

func testDeps(clock Clock) deps {
	return deps{
		reader: newDefaultReader(messages.JsonCodec),
		codec:  messages.JsonCodec,
		clock:  clock,
		tempID: GenTempID,
	}
}

// newTestImpl builds a gateway with injected clock and JSON codec.
func newTestImpl(clock Clock) *Impl {
	impl, err := NewServer(&Options{
		ID:        "g",
		SecretKey: "test-secret",
		Clock:     clock,
		Codec:     messages.JsonCodec,
		Reader:    newDefaultReader(messages.JsonCodec),
	})
	if err != nil {
		panic(err)
	}
	return impl
}

// attachClient creates a client bound to impl with a controllable connection,
// registers it, and returns it. cfg may be nil for defaults.
func attachClient(impl *Impl, tc *testConn, clock Clock, id ID, cfg *ClientConfig, h MessageHandler) DefaultClient {
	cli := newClientWithDeps(tc, impl, h, cfg, testDeps(clock))
	cli.SetID(id)
	impl.AddClient(cli)
	return cli
}

// waitFor polls cond until it holds or timeout elapses. Real time is used only
// to synchronize with client goroutines; the logic under test uses the fake clock.
func waitFor(cond func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return cond()
}

func mustTempID(t *testing.T, gate string) ID {
	id, err := GenTempID(gate)
	assert.NoError(t, err)
	return id
}

// authMessage builds an authenticate message carrying an encrypted credential.
func authMessage(t *testing.T, crypto CredentialCrypto, version int, cred *ClientAuthCredentials) *messages.GlideMessage {
	enc, err := crypto.EncryptCredentials(cred)
	assert.NoError(t, err)
	ec := EncryptedCredential{Version: version, Credential: string(enc)}
	return messages.NewMessage(1, messages.ActionAuthenticate, &ec)
}

func hasAction(actions []string, want string) bool {
	for _, a := range actions {
		if a == want {
			return true
		}
	}
	return false
}

func countAction(actions []string, want string) int {
	n := 0
	for _, a := range actions {
		if a == want {
			n++
		}
	}
	return n
}
