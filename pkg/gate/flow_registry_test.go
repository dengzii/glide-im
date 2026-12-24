package gate

import (
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

func TestFlowRegistry_AddRegistersAndNotifiesOnline(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	rec := &notifRecorder{}
	impl.SetMessageHandler(rec.handler())
	tc := newTestConn()
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, quietConfig(false), nil)

	assert.Equal(t, cli, impl.GetClient(id))
	assert.True(t, hasAction(rec.actions(), string(messages.ActionInternalOnline)))
}

func TestFlowRegistry_DuplicateAddReplacesOld(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	rec := &notifRecorder{}
	impl.SetMessageHandler(rec.handler())
	id := mustTempID(t, "g")

	tc1 := newTestConn()
	cli1 := attachClient(impl, tc1, clock, id, quietConfig(false), nil)
	cli1.Run()

	tc2 := newTestConn()
	cli2 := attachClient(impl, tc2, clock, id, quietConfig(false), nil)

	assert.Equal(t, cli2, impl.GetClient(id), "new client replaces old under the same ID")
	assert.True(t, waitFor(func() bool { return !cli1.IsRunning() }, 2*time.Second), "old connection must be exited, not leaked")
	assert.True(t, hasAction(rec.actions(), string(messages.ActionInternalOffline)))
	assert.True(t, hasAction(rec.actions(), string(messages.ActionInternalOnline)))
}

func TestFlowRegistry_SetClientIDMovesAndNotifies(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	rec := &notifRecorder{}
	impl.SetMessageHandler(rec.handler())
	tc := newTestConn()
	oldID := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, oldID, quietConfig(false), nil)

	newID := NewID2("user1")
	assert.NoError(t, impl.SetClientID(oldID, newID))

	registered := NewID("g", "user1", "")
	assert.Equal(t, cli, impl.GetClient(registered))
	assert.Nil(t, impl.GetClient(oldID))
	assert.Equal(t, registered, cli.GetInfo().ID)
	assert.NoError(t, impl.EnqueueMessage(registered, messages.NewMessage(1, messages.ActionHeartbeat, nil)))

	actions := rec.actions()
	assert.True(t, hasAction(actions, string(messages.ActionInternalOffline)))
	assert.True(t, hasAction(actions, string(messages.ActionInternalOnline)))
}

func TestFlowRegistry_EnqueueMessageToUser(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	attachClient(impl, newTestConn(), clock, NewID("g", "userX", ""), quietConfig(false), nil)
	attachClient(impl, newTestConn(), clock, NewID("g", "userX", "1"), quietConfig(false), nil)

	msg := messages.NewMessage(1, messages.ActionHeartbeat, nil)
	assert.True(t, impl.EnqueueMessageToUser("userX", msg), "delivers to online devices")
	assert.False(t, impl.EnqueueMessageToUser("nobody", msg), "unknown user has no devices")

	assert.NoError(t, impl.ExitClient(NewID("g", "userX", "1")))
	assert.True(t, impl.EnqueueMessageToUser("userX", msg), "remaining device still receives")

	assert.NoError(t, impl.ExitClient(NewID("g", "userX", "")))
	assert.False(t, impl.EnqueueMessageToUser("userX", msg), "device registry cleaned up on exit")
}

func TestFlowRegistry_SetClientIDErrors(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	id := mustTempID(t, "g")
	attachClient(impl, newTestConn(), clock, id, quietConfig(false), nil)

	assert.ErrorIs(t, impl.SetClientID(NewID2("missing"), NewID2("x")), ErrClientNotExist)
	assert.ErrorIs(t, impl.SetClientID(id, id), ErrClientAlreadyExist)
	assert.ErrorIs(t, impl.ExitClient(NewID2("missing")), ErrClientNotExist)
}

func TestFlowRegistry_ExitClientRemovesAndNotifies(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	rec := &notifRecorder{}
	impl.SetMessageHandler(rec.handler())
	tc := newTestConn()
	id := mustTempID(t, "g")
	cli := attachClient(impl, tc, clock, id, quietConfig(false), nil)
	cli.Run()

	assert.NoError(t, impl.ExitClient(id))
	assert.Nil(t, impl.GetClient(id))
	assert.True(t, waitFor(func() bool { return !cli.IsRunning() }, 2*time.Second))
	assert.True(t, waitFor(tc.isClosed, 2*time.Second))
	assert.True(t, hasAction(rec.actions(), string(messages.ActionInternalOffline)))
}

func TestFlowRegistry_UpdateClient(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	id := mustTempID(t, "g")
	cli := attachClient(impl, newTestConn(), clock, id, quietConfig(false), nil)

	// Not authenticated yet.
	assert.ErrorIs(t, impl.UpdateClient(id, &ClientSecrets{MessageDeliverSecret: "s"}), ErrClientNotAuthenticated)
	// Not exist.
	assert.ErrorIs(t, impl.UpdateClient(NewID2("ghost"), &ClientSecrets{}), ErrClientNotExist)

	// Copy-on-write update.
	original := &ClientAuthCredentials{UserID: "u", Secrets: &ClientSecrets{MessageDeliverSecret: "old"}}
	cli.SetCredentials(original)
	assert.NoError(t, impl.UpdateClient(id, &ClientSecrets{MessageDeliverSecret: "new"}))
	assert.Equal(t, "old", original.Secrets.MessageDeliverSecret, "shared credentials must not be mutated in place")
	assert.Equal(t, "new", cli.GetCredentials().Secrets.MessageDeliverSecret)
}

func TestFlowRegistry_GetAll(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	attachClient(impl, newTestConn(), clock, NewID("g", "a", ""), quietConfig(false), nil)
	attachClient(impl, newTestConn(), clock, NewID("g", "b", ""), quietConfig(false), nil)
	all := impl.GetAll()
	assert.Len(t, all, 2)
	assert.Contains(t, all, NewID("g", "a", ""))
	assert.Contains(t, all, NewID("g", "b", ""))
}

// The message handler runs outside the gateway lock, so it may call back into
// the gateway without deadlocking.
func TestFlowRegistry_HandlerCallbackNoDeadlock(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	impl.SetMessageHandler(func(i *Info, m *messages.GlideMessage) {
		if m.Action == string(messages.ActionInternalOnline) {
			_ = impl.GetClient(i.ID)
			_ = impl.EnqueueMessage(i.ID, messages.NewMessage(1, messages.ActionHeartbeat, nil))
		}
	})

	done := make(chan struct{})
	go func() {
		attachClient(impl, newTestConn(), clock, mustTempID(t, "g"), quietConfig(false), nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handler callback deadlocked the gateway")
	}
}

func TestFlowRegistry_ShutdownExitsAll(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	tc1 := newTestConn()
	tc2 := newTestConn()
	c1 := attachClient(impl, tc1, clock, NewID("g", "a", ""), quietConfig(false), nil)
	c2 := attachClient(impl, tc2, clock, NewID("g", "b", ""), quietConfig(false), nil)
	c1.Run()
	c2.Run()

	impl.Shutdown()
	assert.True(t, waitFor(func() bool { return !c1.IsRunning() && !c2.IsRunning() }, 2*time.Second))
	assert.Empty(t, impl.GetAll())
}
