// Package world_channel broadcasts user presence (online/offline) to all
// connected users.
//
// Presence events are coalesced into a short batch window and delivered as a
// single batched channel message (ChatMessage.Type = PresenceBatchType,
// Content = JSON array of PresenceEvent). Per-event publishing fanned out
// O(N^2) messages during connection waves; batching reduces this to
// O(N × windows). Subscriptions are quiet so Subscribe/Unsubscribe do not add
// their own per-event notifications or full member-list pushes.
package world_channel

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/mid"
	"github.com/glide-im/glide/pkg/subscription"
	"github.com/glide-im/glide/pkg/subscription/subscription_impl"
)

// PresenceBatchType is the ChatMessage.Type of a batched presence update.
// Content is a JSON array of PresenceEvent. Single-event legacy types were
// 100 (online) and 101 (offline).
const PresenceBatchType = 102

// presenceBatchWindow is how long presence events accumulate before one
// fanout. Larger windows coalesce more aggressively at the cost of presence
// latency.
const presenceBatchWindow = 200 * time.Millisecond

// PresenceEvent is one online/offline transition in a batch.
type PresenceEvent struct {
	UID    string `json:"uid"`
	Online bool   `json:"online"`
}

var (
	sub    subscription_impl.SubscribeWrap
	chanId = subscription.ChanID("the_world_channel")

	presenceMu sync.Mutex
	pending    []PresenceEvent
	batchTimer *time.Timer
)

func EnableWorldChannel(subscribe subscription_impl.SubscribeWrap) error {
	err := subscribe.CreateChannel(chanId, &subscription.ChanInfo{
		ID: chanId,
	})
	if err != nil {
		return err
	}
	err = subscribe.Subscribe(chanId, "system", &subscription_impl.SubscriberOptions{Perm: subscription_impl.PermWrite})
	if err != nil {
		return err
	}
	presenceMu.Lock()
	sub = subscribe
	presenceMu.Unlock()
	return nil
}

func currentSub() subscription_impl.SubscribeWrap {
	presenceMu.Lock()
	s := sub
	presenceMu.Unlock()
	return s
}

// OnUserOnline runs synchronously on the connection lifecycle path. Do not move
// this work to a delayed goroutine: a later offline event must not be followed by
// a stale online subscription for an already disconnected user. Only the
// broadcast is batched; subscription changes stay synchronous and ordered.
func OnUserOnline(id gate.ID) {
	s := currentSub()
	if s == nil || id.IsTemp() {
		return
	}
	myId := subscription.SubscriberID(id.UID())
	err := s.Subscribe(chanId, myId,
		&subscription_impl.SubscriberOptions{Perm: subscription_impl.PermRead | subscription_impl.PermWrite, Quiet: true})
	if err != nil {
		logger.E("world channel subscribe online user %s: %v", id.UID(), err)
		return
	}
	queuePresence(id.UID(), true)
}

func OnUserOffline(id gate.ID) {
	s := currentSub()
	if s == nil || id.IsTemp() {
		return
	}
	if err := s.UnSubscribe(chanId, subscription.SubscriberID(id.UID())); err != nil {
		logger.D("world channel unsubscribe offline user %s: %v", id.UID(), err)
	}
	queuePresence(id.UID(), false)
}

func queuePresence(uid string, online bool) {
	presenceMu.Lock()
	pending = append(pending, PresenceEvent{UID: uid, Online: online})
	if batchTimer == nil {
		batchTimer = time.AfterFunc(presenceBatchWindow, flushPresence)
	}
	presenceMu.Unlock()
}

func flushPresence() {
	presenceMu.Lock()
	events := pending
	pending = nil
	batchTimer = nil
	s := sub
	presenceMu.Unlock()
	if len(events) == 0 || s == nil {
		return
	}
	content, err := json.Marshal(events)
	if err != nil {
		logger.E("world channel marshal presence batch: %v", err)
		return
	}
	b := &messages.ChatMessage{
		Mid:     mid.Next(),
		Seq:     0,
		From:    "system",
		To:      string(chanId),
		Type:    PresenceBatchType,
		Content: string(content),
		SendAt:  time.Now().Unix(),
	}
	_ = s.Publish(chanId, &subscription_impl.PublishMessage{
		From:    "system",
		Type:    subscription_impl.TypeMessage,
		Message: messages.NewMessage(0, messages.ActionGroupMessage, b),
	})
}
