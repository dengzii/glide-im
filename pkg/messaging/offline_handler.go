package messaging

import (
	"context"
	"time"

	"github.com/glide-im/glide/internal/pkg/db"
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

const (
	KeyRedisOfflineMsgPrefix = "im:msg:offline:"
)

var StoreOfflineMessage = false

func offlineMessageHandler(_ *MessageHandlerImpl, _ *gate.Info, m *messages.GlideMessage) {
	if !StoreOfflineMessage {
		return
	}
	if m.GetAction() == messages.ActionChatMessage || m.GetAction() == messages.ActionChatMessageResend {
		c := messages.ChatMessage{}
		err := m.Data.Deserialize(&c)
		if err != nil {
			logger.E("deserialize chat message error: %v", err)
			return
		}
		bytes, err := messages.JsonCodec.Encode(m)
		if err != nil {
			logger.E("deserialize chat message error: %v", err)
			return
		}
		storeOfflineMessage(m.To, string(bytes))
	}
}

func storeOfflineMessage(to string, msg string) {
	key := KeyRedisOfflineMsgPrefix + to
	db.Redis.SAdd(context.Background(), key, msg)
	// TODO 2022-6-22 16:56:57 do not reset expire on new offline message arrived
	// use fixed time segment save offline msg reset segment only.
	db.Redis.Expire(context.Background(), key, time.Hour*24*2)
}

// PushOfflineMessage loads all Redis-backed offline messages for id and queues
// them for delivery. Malformed entries are skipped without stopping the rest.
func PushOfflineMessage(h *MessageInterfaceImpl, id string) {
	key := KeyRedisOfflineMsgPrefix + id
	members, err := db.Redis.SMembers(context.Background(), key).Result()
	if err != nil {
		logger.ErrE("push offline msg error", err)
		return
	}
	for _, member := range members {
		msg := messages.NewEmptyMessage()
		err := messages.JsonCodec.Decode([]byte(member), msg)
		if err != nil {
			logger.ErrE("deserialize redis offline msg error", err)
			continue
		}
		id2 := gate.NewID2(id)
		_ = h.GetClientInterface().EnqueueMessage(id2, msg)
	}

	// AckOfflineMessage(id)
}

// AckOfflineMessage deletes the user's offline-message set after acknowledgement.
func AckOfflineMessage(id string) {
	key := KeyRedisOfflineMsgPrefix + id
	result, err := db.Redis.Del(context.Background(), key).Result()
	if err != nil {
		logger.ErrE("remove offline message error", err)
	}
	logger.I("user %s ack %d offline messages", id, result)
}
