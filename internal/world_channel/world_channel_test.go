package world_channel

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/subscription"
	"github.com/glide-im/glide/pkg/subscription/subscription_impl"
)

type recordingWorldSubscription struct {
	mu          sync.Mutex
	subscribers map[subscription.SubscriberID]bool
	published   []subscription.Message
}

func newRecordingWorldSubscription() *recordingWorldSubscription {
	return &recordingWorldSubscription{subscribers: make(map[subscription.SubscriberID]bool)}
}

func (s *recordingWorldSubscription) CreateChannel(subscription.ChanID, *subscription.ChanInfo) error {
	return nil
}

func (s *recordingWorldSubscription) Subscribe(_ subscription.ChanID, id subscription.SubscriberID, _ interface{}) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribers[id] = true
	return nil
}

func (s *recordingWorldSubscription) UnSubscribe(_ subscription.ChanID, id subscription.SubscriberID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.subscribers[id] {
		return errors.New(subscription.ErrNotSubscribed)
	}
	delete(s.subscribers, id)
	return nil
}

func (s *recordingWorldSubscription) UpdateSubscriber(subscription.ChanID, subscription.SubscriberID, interface{}) error {
	return nil
}

func (s *recordingWorldSubscription) RemoveChannel(subscription.ChanID) error { return nil }
func (s *recordingWorldSubscription) UpdateChannel(subscription.ChanID, *subscription.ChanInfo) error {
	return nil
}
func (s *recordingWorldSubscription) Publish(_ subscription.ChanID, msg subscription.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.published = append(s.published, msg)
	return nil
}

func (s *recordingWorldSubscription) hasSubscriber(id subscription.SubscriberID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.subscribers[id]
}

func (s *recordingWorldSubscription) publishCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.published)
}

// resetPresenceState stops any pending batch timer so tests do not leak
// flushes into each other.
func resetPresenceState(t *testing.T, previous subscription_impl.SubscribeWrap) {
	t.Cleanup(func() {
		presenceMu.Lock()
		if batchTimer != nil {
			batchTimer.Stop()
			batchTimer = nil
		}
		pending = nil
		sub = previous
		presenceMu.Unlock()
	})
}

func TestRapidOnlineOfflineLeavesNoStaleSubscription(t *testing.T) {
	resetPresenceState(t, sub)
	recorder := newRecordingWorldSubscription()
	if err := EnableWorldChannel(recorder); err != nil {
		t.Fatal(err)
	}

	id := gate.NewID("node1", "900891", "")
	started := time.Now()
	for iteration := 0; iteration < 2; iteration++ {
		OnUserOnline(id)
		if !recorder.hasSubscriber("900891") {
			t.Fatal("online user was not subscribed")
		}
		OnUserOffline(id)
		if recorder.hasSubscriber("900891") {
			t.Fatal("offline user remained subscribed")
		}
	}
	// Fixed delays used to allow an online event to outlive its corresponding
	// offline event. The lifecycle path should now complete without sleeping.
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("presence transitions contain unexpected delays: %s", elapsed)
	}
}

func TestPresenceEventsAreBatched(t *testing.T) {
	resetPresenceState(t, sub)
	recorder := newRecordingWorldSubscription()
	if err := EnableWorldChannel(recorder); err != nil {
		t.Fatal(err)
	}

	const users = 50
	for i := 0; i < users; i++ {
		OnUserOnline(gate.NewID("node1", fmt.Sprintf("91%04d", i), ""))
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && recorder.publishCount() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if n := recorder.publishCount(); n != 1 {
		t.Fatalf("publishes = %d, want exactly 1 batch for %d events", n, users)
	}

	recorder.mu.Lock()
	published := recorder.published[0]
	recorder.mu.Unlock()
	pm, ok := published.(*subscription_impl.PublishMessage)
	if !ok {
		t.Fatalf("unexpected publish type %T", published)
	}
	var cm messages.ChatMessage
	if err := pm.Message.Data.Deserialize(&cm); err != nil {
		t.Fatal(err)
	}
	if cm.Type != PresenceBatchType {
		t.Fatalf("batch type = %d, want %d", cm.Type, PresenceBatchType)
	}
	var events []PresenceEvent
	if err := json.Unmarshal([]byte(cm.Content), &events); err != nil {
		t.Fatal(err)
	}
	if len(events) != users {
		t.Fatalf("batch events = %d, want %d", len(events), users)
	}
	for _, e := range events {
		if !e.Online {
			t.Fatalf("unexpected offline event in online-only batch: %+v", e)
		}
	}
}
