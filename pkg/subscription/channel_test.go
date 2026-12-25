package subscription

import (
	"crypto/md5"
	"fmt"
	"testing"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func normalOptions() *SubscriberOptions {
	return &SubscriberOptions{Perm: PermRead | PermWrite, Quiet: true}
}

func mockNewChannel(t *testing.T, id ChanID) *MemoryChannel {
	t.Helper()
	channel, err := NewChannel(id, &mockGate{}, &mockStore{}, &mockStore{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, channel.Close()) })
	return channel
}

type mockGate struct{}

func (m mockGate) SetClientID(old gate.ID, new_ gate.ID) error { panic("not implemented") }
func (m mockGate) UpdateClient(id gate.ID, info *gate.ClientSecrets) error {
	panic("not implemented")
}
func (m mockGate) ExitClient(id gate.ID) error                          { panic("not implemented") }
func (m mockGate) GetClient(id gate.ID) gate.Client                     { panic("not implemented") }
func (m mockGate) GetAll() map[gate.ID]gate.Info                        { panic("not implemented") }
func (m mockGate) SetMessageHandler(h gate.MessageHandler)              { panic("not implemented") }
func (m mockGate) AddClient(cs gate.Client)                             { panic("not implemented") }
func (m mockGate) EnqueueMessage(gate.ID, *messages.GlideMessage) error { return nil }
func (m mockGate) EnqueueMessageToUser(string, *messages.GlideMessage) bool {
	return true
}

type mockSeqStore struct {
	segmentLen int64
	nextSeq    int64
}

func (m *mockSeqStore) NextSegmentSequence(ChanID, ChanInfo) (int64, int64, error) {
	seq := m.nextSeq
	m.nextSeq += m.segmentLen
	return seq, m.segmentLen, nil
}

func validNotify(from SubscriberID) *PublishMessage {
	return &PublishMessage{
		From:    from,
		Type:    TypeNotify,
		Message: messages.NewMessage(0, messages.ActionGroupNotify, nil),
	}
}

func TestChannelPublishNotify(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("test", normalOptions()))
	for i := 0; i < 3; i++ {
		require.NoError(t, channel.Publish(validNotify("test")))
	}
	require.NoError(t, channel.Close())
}

func TestChannelPublishRejectsInvalidInput(t *testing.T) {
	channel := mockNewChannel(t, "test")

	assert.ErrorIs(t, channel.Publish(nil), errInvalidMessage)
	assert.ErrorIs(t, channel.Publish((*PublishMessage)(nil)), errInvalidMessage)
	assert.ErrorIs(t, channel.Publish(&PublishMessage{Type: TypeNotify}), errInvalidMessage)
	assert.ErrorIs(t, channel.Publish(&PublishMessage{
		Type:    99,
		Message: messages.NewEmptyMessage(),
	}), errUnknownMessageType)
}

func TestChannelPublishChecksPermissions(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("reader", &SubscriberOptions{Perm: PermRead, Quiet: true}))
	assert.ErrorIs(t, channel.Publish(validNotify("reader")), errPermissionDeniedWrite)
	assert.ErrorIs(t, channel.Publish(validNotify("missing")), errNotMemberOfChannel)
}

func TestChannelMutedAllowsAdminOrSystem(t *testing.T) {
	for _, test := range []struct {
		name    string
		perm    Permission
		wantErr error
	}{
		{name: "ordinary member", perm: PermWrite, wantErr: errChannelMuted},
		{name: "admin", perm: PermWrite | PermAdmin},
		{name: "system", perm: PermWrite | PermSystem},
		{name: "system admin", perm: PermWrite | PermAdmin | PermSystem},
	} {
		t.Run(test.name, func(t *testing.T) {
			channel := mockNewChannel(t, "test")
			require.NoError(t, channel.Update(&ChanInfo{Muted: true}))
			require.NoError(t, channel.Subscribe("writer", &SubscriberOptions{Perm: test.perm, Quiet: true}))
			assert.ErrorIs(t, channel.Publish(validNotify("writer")), test.wantErr)
		})
	}
}

func TestChannelSystemMessageIsAccepted(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("writer", normalOptions()))
	message := validNotify("writer")
	message.Type = TypeSystem
	require.NoError(t, channel.Publish(message))
	require.NoError(t, channel.Close())
}

func TestChannelNextSeq(t *testing.T) {
	sequences := &mockSeqStore{segmentLen: 4}
	channel, err := NewChannel("test", &mockGate{}, &mockStore{}, sequences)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, channel.Close()) })

	for expected := int64(1); expected < 20; expected++ {
		seq, err := channel.nextSeq()
		require.NoError(t, err)
		assert.Equal(t, expected, seq)
	}
}

func TestChannelRejectsEmptySequenceSegment(t *testing.T) {
	channel, err := NewChannel("test", &mockGate{}, &mockStore{}, &mockSeqStore{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, channel.Close()) })
	_, err = channel.nextSeq()
	assert.ErrorIs(t, err, errInvalidSequenceSegment)
}

func TestChannelSubscribeAndUpdate(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("subscriber", normalOptions()))
	require.NoError(t, channel.UpdateSubscriber("subscriber", &SubscriberOptions{Perm: PermNone, Quiet: true}))
	assert.Equal(t, PermNone, channel.subscribers["subscriber"].permission())

	assert.ErrorIs(t, channel.UpdateSubscriber("missing", normalOptions()), ErrNotSubscribed)
	assert.Equal(t, []string{"subscriber"}, channel.GetSubscribers())
}

func TestChannelUnsubscribe(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("subscriber", normalOptions()))
	require.NoError(t, channel.Unsubscribe("subscriber"))
	assert.ErrorIs(t, channel.Unsubscribe("subscriber"), ErrNotSubscribed)
}

func TestChannelUpdateAllMetadata(t *testing.T) {
	channel := mockNewChannel(t, "test")
	parent := ChanID("parent")
	update := &ChanInfo{
		ID:      "test",
		Type:    7,
		Muted:   true,
		Blocked: true,
		Secret:  "secret",
		Parent:  &parent,
		Child:   []ChanID{"child-a", "child-b"},
	}
	require.NoError(t, channel.Update(update))
	assert.Equal(t, ChanType(7), channel.info.Type)
	assert.True(t, channel.info.Muted)
	assert.True(t, channel.info.Blocked)
	assert.Equal(t, "secret", channel.info.Secret)
	assert.Equal(t, parent, *channel.info.Parent)
	assert.Equal(t, update.Child, channel.info.Child)

	parent = "changed"
	update.Child[0] = "changed"
	assert.Equal(t, ChanID("parent"), *channel.info.Parent)
	assert.Equal(t, ChanID("child-a"), channel.info.Child[0])

	mismatched := *update
	mismatched.ID = "other"
	assert.ErrorIs(t, channel.Update(&mismatched), errChannelIDMismatch)
}

func TestChannelClose(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Subscribe("subscriber", normalOptions()))
	require.NoError(t, channel.Close())
	assert.ErrorIs(t, channel.Publish(validNotify("subscriber")), ErrChanClosed)
	assert.ErrorIs(t, channel.Subscribe("other", normalOptions()), ErrChanClosed)
	require.NoError(t, channel.Close())
}

func TestChannelClosedUpdateClosesChannel(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Update(&ChanInfo{Closed: true}))
	assert.ErrorIs(t, channel.Publish(validNotify("subscriber")), ErrChanClosed)
}

func TestChannelTicketRequiredForJoinAndPermissionUpdate(t *testing.T) {
	channel := mockNewChannel(t, "test")
	require.NoError(t, channel.Update(&ChanInfo{Secret: "ABC"}))
	options := normalOptions()
	options.Ticket = subscriberTicket(options.Perm, "subscriber", "ABC")
	require.NoError(t, channel.Subscribe("subscriber", options))

	assert.ErrorIs(t, channel.UpdateSubscriber("subscriber", &SubscriberOptions{
		Perm: PermAdmin | PermWrite,
	}), errInvalidTicket)
	assert.Equal(t, normalOptions().Perm, channel.subscribers["subscriber"].permission())

	adminOptions := &SubscriberOptions{Perm: PermAdmin | PermWrite, Quiet: true}
	adminOptions.Ticket = subscriberTicket(adminOptions.Perm, "subscriber", "ABC")
	require.NoError(t, channel.UpdateSubscriber("subscriber", adminOptions))
	assert.Equal(t, adminOptions.Perm, channel.subscribers["subscriber"].permission())
}

func subscriberTicket(perm Permission, id SubscriberID, secret string) string {
	content := fmt.Sprintf("%d_%s_%s", perm, id, secret)
	return fmt.Sprintf("%x", md5.Sum([]byte(content)))
}
