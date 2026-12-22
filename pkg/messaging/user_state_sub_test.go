package messaging

import (
	"testing"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingStateGateway struct {
	targets       []gate.ID
	notifications []*messages.GlideMessage
}

func (g *recordingStateGateway) SetClientID(old gate.ID, new_ gate.ID) error { return nil }

func (g *recordingStateGateway) UpdateClient(id gate.ID, info *gate.ClientSecrets) error {
	return nil
}

func (g *recordingStateGateway) ExitClient(id gate.ID) error { return nil }

func (g *recordingStateGateway) EnqueueMessage(id gate.ID, message *messages.GlideMessage) error {
	g.targets = append(g.targets, id)
	g.notifications = append(g.notifications, message)
	return nil
}

func TestUserStateNotifications(t *testing.T) {
	gateway := &recordingStateGateway{}
	state := NewUserState(gateway)
	subscribers := map[string]byte{"observer": 0}

	state.notifyOnline(gate.NewID2("10001"), subscribers)
	state.notifyOffline(gate.NewID2("10001"), subscribers)

	require.Len(t, gateway.notifications, 2)
	for i, expectedOnline := range []bool{true, false} {
		notification := gateway.notifications[i]
		assert.Equal(t, gate.NewID2("observer"), gateway.targets[i])
		assert.Equal(t, string(messages.ActionNotifyUserState), notification.Action)
		data, ok := notification.Data.GetData().(UserStateData)
		require.True(t, ok)
		assert.Equal(t, "10001", data.Uid)
		assert.Equal(t, expectedOnline, data.Online)
	}
}

func TestUserStateOfflineRemovesReverseSubscriptions(t *testing.T) {
	state := NewUserState(&recordingStateGateway{})
	observerID := gate.NewID2("observer")
	request := messages.NewMessage(1, messages.ActionApiSubUserState, &StateSubscribeData{
		Uids: []string{"10001", "10002"},
	})

	err := state.subUserStateApi(&gate.Info{ID: observerID}, request)
	require.NoError(t, err)
	require.Contains(t, state.subscribers["10001"], "observer")
	require.Contains(t, state.subscribers["10002"], "observer")

	state.onUserOffline(observerID)

	assert.NotContains(t, state.subscribers["10001"], "observer")
	assert.NotContains(t, state.subscribers["10002"], "observer")
	assert.NotContains(t, state.mySubs, "observer")
}
