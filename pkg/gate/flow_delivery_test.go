package gate

import (
	"sync"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

func TestFlowDelivery_FIFOOrdering(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()

	const n = 50
	for i := 0; i < n; i++ {
		assert.NoError(t, cli.EnqueueMessage(messages.NewMessage(int64(i), messages.ActionChatMessage, nil)))
	}
	assert.True(t, waitFor(func() bool { return len(tc.written()) == n }, 3*time.Second))
	for i, b := range tc.written() {
		m := messages.NewEmptyMessage()
		assert.NoError(t, messages.JsonCodec.Decode(b, m))
		assert.Equal(t, int64(i), m.Seq, "per-client FIFO order must be preserved")
	}
	cli.Exit()
}

func TestFlowDelivery_QueueFullReturnsError(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	// No Run => no consumer, so the buffer fills deterministically.
	for i := 0; i < messageQueueSize; i++ {
		assert.NoError(t, cli.EnqueueMessage(messages.NewMessage(int64(i), messages.ActionHeartbeat, nil)))
	}
	err := cli.EnqueueMessage(messages.NewMessage(999, messages.ActionHeartbeat, nil))
	assert.ErrorIs(t, err, ErrQueueFull, "a full queue must surface an error, not silently drop")
}

func TestFlowDelivery_ClosedClientRejected(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()
	cli.Exit()
	assert.ErrorIs(t, cli.EnqueueMessage(messages.NewMessage(1, messages.ActionHeartbeat, nil)), ErrClientClosed)
}

func TestFlowDelivery_GatewayRouting(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	attachClient(impl, tc, clock, NewID("g", "user", ""), quietConfig(false), nil)
	impl.GetClient(NewID("g", "user", "")).Run()

	// Addressable via a gateway-less ID (SetGateway fills it in).
	assert.NoError(t, impl.EnqueueMessage(NewID2("user"), messages.NewMessage(1, messages.ActionChatMessage, nil)))
	assert.True(t, waitFor(func() bool { return len(tc.written()) == 1 }, 2*time.Second))

	assert.ErrorIs(t, impl.EnqueueMessage(NewID2("ghost"), messages.NewMessage(1, messages.ActionChatMessage, nil)), ErrClientNotExist)
}

func TestFlowDelivery_GatewayPreservesOrder(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	attachClient(impl, tc, clock, NewID("g", "user", ""), quietConfig(false), nil)
	impl.GetClient(NewID("g", "user", "")).Run()

	const n = 30
	for i := 0; i < n; i++ {
		assert.NoError(t, impl.EnqueueMessage(NewID2("user"), messages.NewMessage(int64(i), messages.ActionChatMessage, nil)))
	}
	assert.True(t, waitFor(func() bool { return len(tc.written()) == n }, 3*time.Second))
	for i, b := range tc.written() {
		m := messages.NewEmptyMessage()
		assert.NoError(t, messages.JsonCodec.Decode(b, m))
		assert.Equal(t, int64(i), m.Seq)
	}
}

func TestFlowDelivery_ConcurrentEnqueueExitRaceFree(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()

	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				_ = cli.EnqueueMessage(messages.NewMessage(int64(i), messages.ActionHeartbeat, nil))
			}
		}()
	}
	time.Sleep(5 * time.Millisecond)
	cli.Exit()
	wg.Wait()
	assert.False(t, cli.IsRunning())
}
