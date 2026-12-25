package subscription

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func validChat(from SubscriberID) *PublishMessage {
	return &PublishMessage{
		From: from,
		Type: TypeMessage,
		Message: messages.NewMessage(0, messages.ActionGroupMessage, &messages.ChatMessage{
			Content: "content",
		}),
	}
}

type blockingGate struct {
	mockGate
	enteredOnce sync.Once
	releaseOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func newBlockingGate() *blockingGate {
	return &blockingGate{entered: make(chan struct{}), release: make(chan struct{})}
}

func (g *blockingGate) EnqueueMessageToUser(string, *messages.GlideMessage) bool {
	g.enteredOnce.Do(func() { close(g.entered) })
	<-g.release
	return true
}

func (g *blockingGate) unblock() {
	g.releaseOnce.Do(func() { close(g.release) })
}

func TestQueueFullDoesNotPersistOrMutateMessage(t *testing.T) {
	gateway := newBlockingGate()
	store := &recordingChatStore{}
	channel, err := NewChannelWithOptions("test", gateway, store, &mockStore{}, ChannelOptions{QueueCapacity: 1})
	require.NoError(t, err)
	t.Cleanup(func() {
		gateway.unblock()
		_ = channel.Close()
	})
	require.NoError(t, channel.Subscribe("writer", normalOptions()))
	require.NoError(t, channel.Publish(validNotify("writer")))
	<-gateway.entered

	message := validChat("writer")
	message.Seq = 99
	originalData := message.Message.Data
	assert.ErrorIs(t, channel.Publish(message), ErrMessageQueueFull)
	assert.Empty(t, store.snapshot())
	assert.Equal(t, int64(99), message.Seq)
	assert.Same(t, originalData, message.Message.Data)
}

type failingStore struct {
	mockStore
	calls atomic.Int32
}

func (s *failingStore) StoreChannelMessage(ChanID, *messages.ChatMessage) error {
	s.calls.Add(1)
	return errors.New("store failed")
}

func TestStoreFailureReleasesQueueReservation(t *testing.T) {
	store := &failingStore{}
	channel, err := NewChannelWithOptions("test", &mockGate{}, store, &mockStore{}, ChannelOptions{QueueCapacity: 1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = channel.Close() })
	require.NoError(t, channel.Subscribe("writer", normalOptions()))

	assert.ErrorContains(t, channel.Publish(validChat("writer")), "store failed")
	require.NoError(t, channel.Publish(validNotify("writer")))
	require.NoError(t, channel.Close())
	assert.Equal(t, int32(1), store.calls.Load())
}

func TestSuccessfulPublishDoesNotMutateCallerMessage(t *testing.T) {
	gateway := &recordingGate{}
	store := &recordingChatStore{}
	channel, err := NewChannel("test", gateway, store, &mockStore{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = channel.Close() })
	require.NoError(t, channel.Subscribe("writer", normalOptions()))

	message := validChat("writer")
	message.Seq = 99
	originalData := message.Message.Data
	require.NoError(t, channel.Publish(message))
	require.NoError(t, channel.Close())

	assert.Equal(t, int64(99), message.Seq)
	assert.Same(t, originalData, message.Message.Data)
	stored := store.snapshot()
	require.Len(t, stored, 1)
	assert.Equal(t, int64(2), stored[0].Seq)
}

type blockingStore struct {
	mockStore
	enteredOnce sync.Once
	releaseOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
}

func newBlockingStore() *blockingStore {
	return &blockingStore{entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *blockingStore) StoreChannelMessage(ChanID, *messages.ChatMessage) error {
	s.enteredOnce.Do(func() { close(s.entered) })
	<-s.release
	return nil
}

func (s *blockingStore) unblock() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func TestCloseWaitsForAcceptedPublishStillInStore(t *testing.T) {
	store := newBlockingStore()
	gateway := &recordingGate{}
	channel, err := NewChannel("test", gateway, store, &mockStore{})
	require.NoError(t, err)
	t.Cleanup(func() {
		store.unblock()
		_ = channel.Close()
	})
	require.NoError(t, channel.Subscribe("writer", normalOptions()))

	publishDone := make(chan error, 1)
	go func() { publishDone <- channel.Publish(validChat("writer")) }()
	<-store.entered

	closeDone := make(chan error, 1)
	go func() { closeDone <- channel.Close() }()
	select {
	case err := <-closeDone:
		t.Fatalf("Close returned before accepted persistence completed: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	store.unblock()
	require.NoError(t, <-publishDone)
	require.NoError(t, <-closeDone)
	assert.Equal(t, 1, gateway.count())
}

func TestMembershipNotificationFailureDoesNotRollbackMembership(t *testing.T) {
	gateway := newBlockingGate()
	channel, err := NewChannelWithOptions("test", gateway, &mockStore{}, &mockStore{}, ChannelOptions{QueueCapacity: 1})
	require.NoError(t, err)
	t.Cleanup(func() {
		gateway.unblock()
		_ = channel.Close()
	})
	require.NoError(t, channel.Subscribe("writer", normalOptions()))
	require.NoError(t, channel.Publish(validNotify("writer")))
	<-gateway.entered

	// Both membership notifications encounter a full queue, but membership is
	// already committed and Subscribe reports that committed state as success.
	require.NoError(t, channel.Subscribe("member", &SubscriberOptions{Perm: PermRead}))
	assert.Contains(t, channel.GetSubscribers(), "member")
}

func TestLegacyUpdatePreservesMetadataAndPatchClearsIt(t *testing.T) {
	channel := mockNewChannel(t, "test")
	parent := ChanID("parent")
	require.NoError(t, channel.Update(&ChanInfo{
		Type:   7,
		Muted:  true,
		Secret: "secret",
		Parent: &parent,
		Child:  []ChanID{"child"},
	}))
	require.NoError(t, channel.Update(&ChanInfo{Muted: false}))
	assert.Equal(t, ChanType(7), channel.info.Type)
	assert.Equal(t, "secret", channel.info.Secret)
	assert.Equal(t, parent, *channel.info.Parent)
	assert.Equal(t, []ChanID{"child"}, channel.info.Child)

	emptySecret := ""
	require.NoError(t, channel.ApplyPatch(ChannelPatch{
		Secret:      &emptySecret,
		ClearParent: true,
		Child:       []ChanID{},
		UpdateChild: true,
	}))
	assert.Empty(t, channel.info.Secret)
	assert.Nil(t, channel.info.Parent)
	assert.Empty(t, channel.info.Child)
}

type countingSequenceStore struct {
	calls atomic.Int32
	info  ChanInfo
}

func (s *countingSequenceStore) NextSegmentSequence(_ ChanID, info ChanInfo) (int64, int64, error) {
	s.calls.Add(1)
	s.info = info
	return 0, 10, nil
}

func TestSequenceAllocationIsLazyAndReceivesMinimalMetadata(t *testing.T) {
	sequences := &countingSequenceStore{}
	channel, err := NewChannel("test", &mockGate{}, &mockStore{}, sequences)
	require.NoError(t, err)
	t.Cleanup(func() { _ = channel.Close() })
	parent := ChanID("parent")
	require.NoError(t, channel.replaceInfo(&ChanInfo{Type: 3, Secret: "secret", Parent: &parent, Child: []ChanID{"child"}}))
	assert.Equal(t, int32(0), sequences.calls.Load())

	_, err = channel.nextSeq()
	require.NoError(t, err)
	assert.Equal(t, int32(1), sequences.calls.Load())
	assert.Equal(t, ChanType(3), sequences.info.Type)
	assert.Empty(t, sequences.info.Secret)
	assert.Nil(t, sequences.info.Parent)
	assert.Nil(t, sequences.info.Child)
}

type userRecordingGate struct {
	mockGate
	mu   sync.Mutex
	uids []string
}

func (g *userRecordingGate) EnqueueMessageToUser(uid string, _ *messages.GlideMessage) bool {
	g.mu.Lock()
	g.uids = append(g.uids, uid)
	g.mu.Unlock()
	return true
}

func TestDirectedPublishChecksOnlyUniqueTargets(t *testing.T) {
	gateway := &userRecordingGate{}
	channel, err := NewChannel("test", gateway, &mockStore{}, &mockStore{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = channel.Close() })
	require.NoError(t, channel.Subscribe("a", normalOptions()))
	require.NoError(t, channel.Subscribe("b", normalOptions()))
	require.NoError(t, channel.Subscribe("c", normalOptions()))

	message := validNotify("a")
	message.To = []SubscriberID{"b", "b", "missing"}
	require.NoError(t, channel.Publish(message))
	require.NoError(t, channel.Close())
	assert.Equal(t, []string{"b"}, gateway.uids)
}

func TestSetGateUpdatesExistingChannels(t *testing.T) {
	first := &recordingGate{}
	second := &recordingGate{}
	service := NewSubscription(&mockStore{}, &mockStore{})
	service.SetGateInterface(first)
	require.NoError(t, service.CreateChannel("test", nil))
	service.SetGateInterface(second)
	require.NoError(t, service.Subscribe("test", "writer", normalOptions()))
	require.NoError(t, service.Publish("test", validNotify("writer")))
	require.NoError(t, service.RemoveChannel("test"))

	assert.Equal(t, 0, first.count())
	assert.Equal(t, 1, second.count())
	require.NoError(t, service.Close())
}

func TestSubscriptionOptionsValidation(t *testing.T) {
	_, err := NewSubscriptionWithOptions(Options{})
	assert.Error(t, err)
	_, err = NewSubscriptionWithOptions(Options{
		Gateway:       &mockGate{},
		MessageStore:  &mockStore{},
		SequenceStore: &mockStore{},
		Channel:       ChannelOptions{QueueCapacity: -1},
	})
	assert.Error(t, err)

	service, err := NewSubscriptionWithOptions(Options{
		Gateway:       &mockGate{},
		MessageStore:  &mockStore{},
		SequenceStore: &mockStore{},
		Channel:       ChannelOptions{QueueCapacity: 1, QueueIdleTimeout: time.Millisecond},
	})
	require.NoError(t, err)
	require.NoError(t, service.CreateChannel("test", nil))
	require.NoError(t, service.Close())
}

func TestSubscriptionCloseClosesAllChannelsAndRejectsCreate(t *testing.T) {
	service := NewSubscription(&mockStore{}, &mockStore{})
	service.SetGateInterface(&mockGate{})
	require.NoError(t, service.CreateChannel("a", nil))
	require.NoError(t, service.CreateChannel("b", nil))
	require.NoError(t, service.Close())
	require.NoError(t, service.Close())
	assert.ErrorIs(t, service.CreateChannel("c", nil), ErrSubscriptionClosed)
	assert.ErrorIs(t, service.Publish("a", validNotify("writer")), ErrChanNotExist)
}

func TestBatchUnknownFlagDoesNotApplyEarlierUpdates(t *testing.T) {
	service := NewSubscription(&mockStore{}, &mockStore{})
	service.SetGateInterface(&mockGate{})
	require.NoError(t, service.CreateChannel("test", nil))
	t.Cleanup(func() { _ = service.Close() })

	err := service.ApplySubscriberUpdates("test", []Update{
		{Flag: SubscriberSubscribe, ID: "writer", Extra: normalOptions()},
		{Flag: 999, ID: "invalid"},
	})
	assert.ErrorIs(t, err, ErrUnknownFlag)
	assert.ErrorIs(t, service.UnSubscribe("test", "writer"), ErrNotSubscribed)
}
