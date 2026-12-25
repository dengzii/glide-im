package subscription

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingGate struct {
	mockGate
	mu       sync.Mutex
	messages []*messages.GlideMessage
}

func (g *recordingGate) EnqueueMessageToUser(_ string, message *messages.GlideMessage) bool {
	g.mu.Lock()
	g.messages = append(g.messages, message)
	g.mu.Unlock()
	return true
}

func (g *recordingGate) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.messages)
}

func newRecordingChannel(t *testing.T, idleTimeout time.Duration) (*MemoryChannel, *recordingGate) {
	t.Helper()
	gateway := &recordingGate{}
	channel, err := NewChannel("test", gateway, &mockStore{}, &mockStore{})
	require.NoError(t, err)
	channel.queueIdleTimeout = idleTimeout
	require.NoError(t, channel.Subscribe("writer", normalOptions()))
	t.Cleanup(func() { require.NoError(t, channel.Close()) })
	return channel, gateway
}

func TestChannelConcurrentPublishUsesOneLosslessQueue(t *testing.T) {
	channel, gateway := newRecordingChannel(t, time.Second)
	const publisherCount = 4
	const messagesPerPublisher = 20

	start := make(chan struct{})
	var publishers sync.WaitGroup
	errs := make(chan error, publisherCount)
	for i := 0; i < publisherCount; i++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			<-start
			for j := 0; j < messagesPerPublisher; j++ {
				if err := channel.Publish(validNotify("writer")); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	close(start)
	publishers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	expected := publisherCount * messagesPerPublisher
	require.Eventually(t, func() bool { return gateway.count() == expected }, 2*time.Second, 5*time.Millisecond)
	require.NoError(t, channel.Close())
	assert.Equal(t, expected, gateway.count())
}

func TestChannelQueueRestartsAfterIdleWithoutDroppingMessages(t *testing.T) {
	channel, gateway := newRecordingChannel(t, 20*time.Millisecond)
	require.NoError(t, channel.Publish(validNotify("writer")))
	require.Eventually(t, func() bool { return gateway.count() == 1 }, time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool {
		channel.queueMu.Lock()
		defer channel.queueMu.Unlock()
		return !channel.queueRunning
	}, time.Second, 5*time.Millisecond)

	require.NoError(t, channel.Publish(validNotify("writer")))
	require.NoError(t, channel.Close())
	assert.Equal(t, 2, gateway.count())
}

func TestChannelCloseDrainsMessagesAcceptedDuringConcurrentPublish(t *testing.T) {
	channel, gateway := newRecordingChannel(t, time.Second)
	const publisherCount = 16
	const attemptsPerPublisher = 50

	start := make(chan struct{})
	var accepted atomic.Int64
	var publishers sync.WaitGroup
	errs := make(chan error, publisherCount)
	for i := 0; i < publisherCount; i++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			<-start
			for j := 0; j < attemptsPerPublisher; j++ {
				err := channel.Publish(validNotify("writer"))
				if err == nil {
					accepted.Add(1)
					continue
				}
				if errors.Is(err, ErrChanClosed) || errors.Is(err, errNotifyQueueFull) {
					continue
				}
				errs <- err
				return
			}
		}()
	}
	close(start)
	require.NoError(t, channel.Close())
	publishers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.Equal(t, int(accepted.Load()), gateway.count())
}

type recordingChatStore struct {
	mockStore
	mu       sync.Mutex
	messages []*messages.ChatMessage
}

func (s *recordingChatStore) StoreChannelMessage(_ ChanID, message *messages.ChatMessage) error {
	s.mu.Lock()
	s.messages = append(s.messages, message)
	s.mu.Unlock()
	return nil
}

func (s *recordingChatStore) snapshot() []*messages.ChatMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*messages.ChatMessage(nil), s.messages...)
}

func TestChannelConcurrentChatPublishKeepsStorageAndDeliveryInSequenceOrder(t *testing.T) {
	messageStore := &recordingChatStore{}
	gateway := &recordingGate{}
	channel, err := NewChannel("test", gateway, messageStore, &mockSeqStore{segmentLen: 7})
	require.NoError(t, err)
	require.NoError(t, channel.Subscribe("writer", normalOptions()))
	t.Cleanup(func() { require.NoError(t, channel.Close()) })

	const publisherCount = 4
	const messagesPerPublisher = 10
	var publishers sync.WaitGroup
	errs := make(chan error, publisherCount)
	for i := 0; i < publisherCount; i++ {
		publishers.Add(1)
		go func(publisher int) {
			defer publishers.Done()
			for j := 0; j < messagesPerPublisher; j++ {
				message := &PublishMessage{
					From: "writer",
					Type: TypeMessage,
					Message: messages.NewMessage(0, messages.ActionGroupMessage, &messages.ChatMessage{
						Content: fmt.Sprintf("%d-%d", publisher, j),
					}),
				}
				if err := channel.Publish(message); err != nil {
					errs <- err
					return
				}
			}
		}(i)
	}
	publishers.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.NoError(t, channel.Close())

	stored := messageStore.snapshot()
	require.Len(t, stored, publisherCount*messagesPerPublisher)
	for index, message := range stored {
		assert.Equal(t, int64(index+1), message.Seq)
	}

	gateway.mu.Lock()
	delivered := append([]*messages.GlideMessage(nil), gateway.messages...)
	gateway.mu.Unlock()
	require.Len(t, delivered, len(stored))
	for index, message := range delivered {
		chatMessage, ok := message.Data.GetData().(*messages.ChatMessage)
		require.True(t, ok)
		assert.Equal(t, int64(index+1), chatMessage.Seq)
	}
}

func TestChannelConcurrentSequenceAllocationIsUniqueAndContiguous(t *testing.T) {
	sequences := &mockSeqStore{segmentLen: 7}
	channel, err := NewChannel("test", &mockGate{}, &mockStore{}, sequences)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, channel.Close()) })

	const goroutineCount = 16
	const sequencesPerGoroutine = 40
	results := make(chan int64, goroutineCount*sequencesPerGoroutine)
	errs := make(chan error, goroutineCount)
	var workers sync.WaitGroup
	for i := 0; i < goroutineCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for j := 0; j < sequencesPerGoroutine; j++ {
				seq, err := channel.nextSeq()
				if err != nil {
					errs <- err
					return
				}
				results <- seq
			}
		}()
	}
	workers.Wait()
	close(results)
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	seen := make(map[int64]struct{}, cap(results))
	for seq := range results {
		if _, duplicate := seen[seq]; duplicate {
			t.Fatalf("duplicate sequence %d", seq)
		}
		seen[seq] = struct{}{}
	}
	require.Len(t, seen, goroutineCount*sequencesPerGoroutine)
	for expected := int64(1); expected <= goroutineCount*sequencesPerGoroutine; expected++ {
		assert.Contains(t, seen, expected)
	}
}
