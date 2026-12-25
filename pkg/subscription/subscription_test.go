package subscription

import (
	"testing"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockStore struct{}

func (m *mockStore) NextSegmentSequence(ChanID, ChanInfo) (int64, int64, error) {
	return 1, 10000, nil
}

func (m *mockStore) StoreChannelMessage(ChanID, *messages.ChatMessage) error {
	return nil
}

func newTestSubscription(t *testing.T, gateway gate.DefaultGateway) (*Subscription, SubscribeWrap) {
	t.Helper()
	if gateway == nil {
		gateway = &mockGate{}
	}
	service := NewSubscription(&mockStore{}, &mockStore{})
	service.SetGateInterface(gateway)
	return service, NewSubscribeWrap(service)
}

func TestSubscriptionPublish(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	id := ChanID("test")
	require.NoError(t, wrapped.CreateChannel(id, nil))
	require.NoError(t, wrapped.Subscribe(id, "test", &SubscriberOptions{Perm: PermWrite, Quiet: true}))
	require.NoError(t, wrapped.Publish(id, validNotify("test")))
	require.NoError(t, wrapped.RemoveChannel(id))
}

func TestSubscriptionPublishNotExist(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	assert.ErrorIs(t, wrapped.Publish("test", validNotify("test")), ErrChanNotExist)
}

func TestSubscriptionCreateChannelExist(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	id := ChanID("test")
	require.NoError(t, wrapped.CreateChannel(id, nil))
	assert.ErrorIs(t, wrapped.CreateChannel(id, nil), ErrChanAlreadyExists)
	require.NoError(t, wrapped.RemoveChannel(id))
}

func TestSubscriptionRemoveChannel(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	require.NoError(t, wrapped.CreateChannel("test", nil))
	require.NoError(t, wrapped.RemoveChannel("test"))
	assert.ErrorIs(t, wrapped.RemoveChannel("test"), ErrChanNotExist)
}

func TestSubscriptionRemoveDrainsAcceptedMessages(t *testing.T) {
	gateway := &recordingGate{}
	_, wrapped := newTestSubscription(t, gateway)
	require.NoError(t, wrapped.CreateChannel("test", nil))
	require.NoError(t, wrapped.Subscribe("test", "writer", normalOptions()))
	require.NoError(t, wrapped.Publish("test", validNotify("writer")))

	// Remove closes the concrete channel and waits for its accepted messages.
	require.NoError(t, wrapped.RemoveChannel("test"))
	assert.Equal(t, 1, gateway.count())
	assert.ErrorIs(t, wrapped.Publish("test", validNotify("writer")), ErrChanNotExist)
}

func TestSubscriptionUpdateDoesNotCreateSubscriber(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	require.NoError(t, wrapped.CreateChannel("test", nil))
	t.Cleanup(func() { require.NoError(t, wrapped.RemoveChannel("test")) })
	assert.ErrorIs(t, wrapped.UpdateSubscriber("test", "missing", normalOptions()), ErrNotSubscribed)
	assert.NoError(t, wrapped.Subscribe("test", "writer", normalOptions()))
}

func TestSubscriptionBatchErrorsPreserveIdentity(t *testing.T) {
	service, wrapped := newTestSubscription(t, nil)
	id := ChanID("test")
	require.NoError(t, wrapped.CreateChannel(id, nil))
	t.Cleanup(func() { require.NoError(t, wrapped.RemoveChannel(id)) })

	err := service.ApplySubscriberUpdates(id, []Update{
		{Flag: SubscriberUnsubscribe, ID: "missing-a"},
		{Flag: SubscriberUpdate, ID: "missing-b", Extra: normalOptions()},
	})
	assert.ErrorIs(t, err, ErrNotSubscribed)

	err = service.ApplySubscriberUpdates(id, []Update{{Flag: 999}})
	assert.ErrorIs(t, err, ErrUnknownFlag)
}

func TestSubscriptionUnsubscribe(t *testing.T) {
	_, wrapped := newTestSubscription(t, nil)
	id := ChanID("test")
	require.NoError(t, wrapped.CreateChannel(id, nil))
	require.NoError(t, wrapped.Subscribe(id, "test", normalOptions()))
	require.NoError(t, wrapped.UnSubscribe(id, "test"))
	assert.ErrorIs(t, wrapped.UnSubscribe(id, "test"), ErrNotSubscribed)
	require.NoError(t, wrapped.RemoveChannel(id))
}
