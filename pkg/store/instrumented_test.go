package store

import (
	"errors"
	"testing"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/subscription"
)

type instrumentedTestMessageStore struct {
	err   error
	calls int
}

func (s *instrumentedTestMessageStore) StoreMessage(*messages.ChatMessage) error {
	s.calls++
	return s.err
}

func (s *instrumentedTestMessageStore) StoreOffline(*messages.ChatMessage) error {
	s.calls++
	return s.err
}

func TestInstrumentMessageStorePreservesResult(t *testing.T) {
	expected := errors.New("store failed")
	backend := &instrumentedTestMessageStore{err: expected}
	store := InstrumentMessageStore("test", backend)
	if err := store.StoreMessage(&messages.ChatMessage{}); !errors.Is(err, expected) {
		t.Fatalf("StoreMessage error = %v", err)
	}
	if err := store.StoreOffline(&messages.ChatMessage{}); !errors.Is(err, expected) {
		t.Fatalf("StoreOffline error = %v", err)
	}
	if backend.calls != 2 {
		t.Fatalf("calls = %d, want 2", backend.calls)
	}
	if InstrumentMessageStore("test", nil) != nil {
		t.Fatal("nil store should remain nil")
	}
}

type instrumentedTestSubscriptionStore struct {
	err error
}

func (s *instrumentedTestSubscriptionStore) NextSegmentSequence(subscription.ChanID, subscription.ChanInfo) (int64, int64, error) {
	return 7, 11, s.err
}

func (s *instrumentedTestSubscriptionStore) StoreChannelMessage(subscription.ChanID, *messages.ChatMessage) error {
	return s.err
}

func TestInstrumentSubscriptionStorePreservesResult(t *testing.T) {
	expected := errors.New("subscription store failed")
	store := InstrumentSubscriptionStore("test", &instrumentedTestSubscriptionStore{err: expected})
	segment, length, err := store.NextSegmentSequence("channel", subscription.ChanInfo{})
	if segment != 7 || length != 11 || !errors.Is(err, expected) {
		t.Fatalf("unexpected result: segment=%d length=%d err=%v", segment, length, err)
	}
	if err := store.StoreChannelMessage("channel", &messages.ChatMessage{}); !errors.Is(err, expected) {
		t.Fatalf("StoreChannelMessage error = %v", err)
	}
	if InstrumentSubscriptionStore("test", nil) != nil {
		t.Fatal("nil store should remain nil")
	}
}
