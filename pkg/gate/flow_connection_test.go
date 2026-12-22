package gate

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/conn"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

// quietConfig disables heartbeat interference for lifecycle tests.
func quietConfig(closeImmediately bool) *ClientConfig {
	return &ClientConfig{
		ClientHeartbeatDuration: time.Hour,
		ServerHeartbeatDuration: time.Hour,
		HeartbeatLostLimit:      3,
		CloseImmediately:        closeImmediately,
	}
}

func TestFlowConnection_RunStartsLoops(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)

	assert.False(t, cli.IsRunning())
	cli.Run()
	assert.True(t, cli.IsRunning())
	cli.Exit()
	assert.False(t, cli.IsRunning())
}

func TestFlowConnection_GracefulExitDrainsQueue(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()

	const n = 10
	for i := 0; i < n; i++ {
		assert.NoError(t, cli.EnqueueMessage(messages.NewMessage(int64(i), messages.ActionHeartbeat, nil)))
	}
	cli.Exit()

	assert.True(t, waitFor(tc.isClosed, 2*time.Second), "connection should close after drain")
	writes := tc.written()
	assert.Len(t, writes, n, "graceful exit must deliver all queued messages")
	// FIFO order preserved.
	for i, b := range writes {
		m := messages.NewEmptyMessage()
		assert.NoError(t, messages.JsonCodec.Decode(b, m))
		assert.Equal(t, int64(i), m.Seq)
	}
}

func TestFlowConnection_ImmediateExitDiscardsQueue(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	tc.writeBlock = make(chan struct{})
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(true), nil)
	cli.Run()

	const n = 5
	for i := 0; i < n; i++ {
		assert.NoError(t, cli.EnqueueMessage(messages.NewMessage(int64(i), messages.ActionHeartbeat, nil)))
	}
	// Wait until the write loop is blocked on the first message, so the rest are
	// guaranteed to still be queued when we exit.
	assert.True(t, waitFor(func() bool { return atomic.LoadInt64(&tc.writeAttempts) >= 1 }, 2*time.Second))

	cli.Exit()
	assert.True(t, waitFor(tc.isClosed, 2*time.Second), "immediate exit closes connection without draining")
	close(tc.writeBlock)

	// The connection is closed, so the in-flight write fails and the remaining
	// queued messages are discarded (none delivered).
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second))
	time.Sleep(20 * time.Millisecond)
	assert.Less(t, len(tc.written()), n, "immediate exit must discard queued messages")
	assert.True(t, IsClientClosed(cli.EnqueueMessage(messages.NewMessage(99, messages.ActionHeartbeat, nil))))
}

func TestFlowConnection_DoubleRunIsNoop(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()
	cli.Run() // must not spawn duplicate loops or panic
	assert.True(t, cli.IsRunning())

	cli.EnqueueMessage(messages.NewMessage(1, messages.ActionHeartbeat, nil))
	assert.True(t, waitFor(func() bool { return len(tc.written()) == 1 }, 2*time.Second))
	cli.Exit()
}

func TestFlowConnection_RunAfterExitIsNoop(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()
	cli.Exit()
	cli.Run()
	assert.False(t, cli.IsRunning(), "Run after Exit must not revive the client")
}

func TestFlowConnection_MessagesBeforeRunAreDelivered(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)

	// Enqueue before Run: channels exist from construction, so nothing is lost.
	assert.NoError(t, cli.EnqueueMessage(messages.NewMessage(7, messages.ActionHeartbeat, nil)))
	cli.Run()
	assert.True(t, waitFor(func() bool { return len(tc.written()) == 1 }, 2*time.Second))
	cli.Exit()
}

func TestFlowConnection_SelfExitRemovesFromGatewayAndNotifies(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	rec := &notifRecorder{}
	impl.SetMessageHandler(rec.handler())
	tc := newTestConn()
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, quietConfig(false), nil)
	cli.Run()

	cli.Exit() // self-exit path
	assert.True(t, waitFor(func() bool { return impl.GetClient(id) == nil }, 2*time.Second))
	assert.True(t, waitFor(func() bool { return hasAction(rec.actions(), string(messages.ActionInternalOffline)) }, 2*time.Second))
}

func TestFlowConnection_WriteErrorTriggersExit(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	tc.setWriteErr(conn.ErrClosed)
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, quietConfig(false), nil)
	cli.Run()

	cli.EnqueueMessage(messages.NewMessage(1, messages.ActionHeartbeat, nil))
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second), "write failure must exit the client")
	assert.True(t, waitFor(func() bool { return impl.GetClient(id) == nil }, 2*time.Second))
}

func TestFlowConnection_ReadErrorTriggersExit(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, quietConfig(false), nil)
	cli.Run()

	tc.feedRaw(nil, conn.ErrClosed)
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second), "read failure must exit the client")
}

func TestFlowConnection_UnauthenticatedMessageExits(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	// Client with empty ID: an inbound non-hello message must cause exit.
	cli := attachClient(impl, tc, clock, "", quietConfig(false), nil)
	cli.Run()

	tc.feedMessage(messages.NewMessage(1, messages.ActionChatMessage, nil))
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second))
}

func TestFlowConnection_EnqueueAfterExitRejected(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()
	cli.Exit()
	assert.True(t, waitFor(func() bool { return tc.isClosed() }, 2*time.Second))
	err := cli.EnqueueMessage(messages.NewMessage(1, messages.ActionHeartbeat, nil))
	assert.ErrorIs(t, err, ErrClientClosed)
}
