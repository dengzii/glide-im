package store

import (
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/metrics"
	"github.com/glide-im/glide/pkg/subscription"
)

type instrumentedMessageStore struct {
	backend string
	store   MessageStore
}

// InstrumentMessageStore measures all MessageStore operations without coupling
// individual storage implementations to Prometheus.
func InstrumentMessageStore(backend string, store MessageStore) MessageStore {
	if store == nil {
		return nil
	}
	return &instrumentedMessageStore{backend: backend, store: store}
}

func (s *instrumentedMessageStore) StoreMessage(message *messages.ChatMessage) error {
	started := time.Now()
	err := s.store.StoreMessage(message)
	metrics.ObserveStore(s.backend, "store_message", started, err)
	return err
}

func (s *instrumentedMessageStore) StoreOffline(message *messages.ChatMessage) error {
	started := time.Now()
	err := s.store.StoreOffline(message)
	metrics.ObserveStore(s.backend, "store_offline", started, err)
	return err
}

type instrumentedSubscriptionStore struct {
	backend string
	store   SubscriptionStore
}

// InstrumentSubscriptionStore measures all SubscriptionStore operations.
func InstrumentSubscriptionStore(backend string, store SubscriptionStore) SubscriptionStore {
	if store == nil {
		return nil
	}
	return &instrumentedSubscriptionStore{backend: backend, store: store}
}

func (s *instrumentedSubscriptionStore) NextSegmentSequence(id subscription.ChanID, info subscription.ChanInfo) (int64, int64, error) {
	started := time.Now()
	segment, length, err := s.store.NextSegmentSequence(id, info)
	metrics.ObserveStore(s.backend, "next_segment_sequence", started, err)
	return segment, length, err
}

func (s *instrumentedSubscriptionStore) StoreChannelMessage(channel subscription.ChanID, message *messages.ChatMessage) error {
	started := time.Now()
	err := s.store.StoreChannelMessage(channel, message)
	metrics.ObserveStore(s.backend, "store_channel_message", started, err)
	return err
}
