package gate

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

func hbConfig(client, server time.Duration, limit int) *ClientConfig {
	return &ClientConfig{
		ClientHeartbeatDuration: client,
		ServerHeartbeatDuration: server,
		HeartbeatLostLimit:      limit,
	}
}

// Client heartbeat: after more than HeartbeatLostLimit missed intervals the
// client must exit.
func TestFlowHeartbeat_ClientLostExits(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, hbConfig(time.Second, time.Hour, 3), nil)
	cli.Run()

	// limit=3 => exit on the 4th consecutive miss.
	for i := 0; i < 3; i++ {
		clock.Advance(time.Second)
		assert.True(t, waitFor(func() bool { return atomic.LoadInt32(&cli.(*UserClient).hbLost) == int32(i+1) }, 2*time.Second))
		assert.True(t, cli.IsRunning(), "must stay running within the lost limit")
	}
	clock.Advance(time.Second)
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second), "must exit after exceeding lost limit")
	assert.True(t, waitFor(func() bool { return impl.GetClient(id) == nil }, 2*time.Second))
}

// Any inbound message resets the lost counter, so an active client never exits.
func TestFlowHeartbeat_InboundMessageResetsLost(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), hbConfig(time.Second, time.Hour, 3), nil)
	cli.Run()
	uc := cli.(*UserClient)

	for i := 0; i < 5; i++ {
		clock.Advance(time.Second) // one miss
		assert.True(t, waitFor(func() bool { return atomic.LoadInt32(&uc.hbLost) == 1 }, 2*time.Second))
		tc.feedMessage(messages.NewMessage(1, messages.ActionHeartbeat, nil))
		assert.True(t, waitFor(func() bool { return atomic.LoadInt32(&uc.hbLost) == 0 }, 2*time.Second), "inbound message must reset lost counter")
	}
	assert.True(t, cli.IsRunning(), "active client must not exit")
	cli.Exit()
}

// On a missed heartbeat below the limit the server sends a heartbeat probe.
func TestFlowHeartbeat_ProbeSentBelowLimit(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), hbConfig(time.Second, time.Hour, 3), nil)
	cli.Run()

	clock.Advance(time.Second)
	assert.True(t, waitFor(func() bool { return hasAction(tc.writtenActions(), string(messages.ActionHeartbeat)) }, 2*time.Second),
		"a heartbeat probe should be sent on a missed interval")
	cli.Exit()
}

// Server heartbeat is emitted periodically while the client is idle.
func TestFlowHeartbeat_ServerHeartbeatPeriodic(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), hbConfig(time.Hour, time.Second, 3), nil)
	cli.Run()

	clock.Advance(time.Second)
	assert.True(t, waitFor(func() bool { return countAction(tc.writtenActions(), string(messages.ActionHeartbeat)) >= 1 }, 2*time.Second))
	clock.Advance(time.Second)
	assert.True(t, waitFor(func() bool { return countAction(tc.writtenActions(), string(messages.ActionHeartbeat)) >= 2 }, 2*time.Second))
	assert.True(t, cli.IsRunning())
	cli.Exit()
}

// Zero/negative durations are sanitized to defaults (no immediate-fire storm).
func TestFlowHeartbeat_ZeroDurationSanitized(t *testing.T) {
	cfg := sanitizeConfig(&ClientConfig{})
	assert.Equal(t, defaultHeartbeatDuration, cfg.ClientHeartbeatDuration)
	assert.Equal(t, defaultServerHeartbeatDuration, cfg.ServerHeartbeatDuration)
	assert.Equal(t, defaultHeartbeatLostLimit, cfg.HeartbeatLostLimit)

	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), &ClientConfig{}, nil)
	cli.Run()
	// Advancing a small amount must not trigger an immediate heartbeat storm.
	clock.Advance(time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	assert.True(t, cli.IsRunning())
	assert.Empty(t, tc.written())
	cli.Exit()
}

// Integration: the production realClock (runtime timers) drives heartbeats.
func TestFlowHeartbeat_RealClockBackend(t *testing.T) {
	impl := newTestImpl(realClock{})
	tc := newTestConn()
	cli := attachClient(impl, tc, realClock{}, mustTempID(t, "g"), &ClientConfig{
		ClientHeartbeatDuration: time.Hour,
		ServerHeartbeatDuration: 500 * time.Millisecond,
		HeartbeatLostLimit:      3,
	}, nil)
	cli.Run()

	assert.True(t, waitFor(func() bool {
		return hasAction(tc.writtenActions(), string(messages.ActionHeartbeat))
	}, 3*time.Second), "realClock must drive server heartbeats")
	cli.Exit()
}
