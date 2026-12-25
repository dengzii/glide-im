package store

import (
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/subscription"
)

// MessageStore persists direct-chat messages and records messages that could not
// be delivered immediately. StoreMessage may assign the server-side message ID.
type MessageStore interface {
	// StoreMessage stores a direct-chat message.
	StoreMessage(message *messages.ChatMessage) error

	// StoreOffline records a message for later delivery to an offline recipient.
	StoreOffline(message *messages.ChatMessage) error
}

// SubscriptionStore persists channel messages and allocates channel sequences.
type SubscriptionStore interface {
	// NextSegmentSequence reserves a sequence segment for a channel and returns
	// its starting sequence and length. Implementations must not overlap segments.
	NextSegmentSequence(id subscription.ChanID, info subscription.ChanInfo) (int64, int64, error)

	// StoreChannelMessage stores a published channel message.
	StoreChannelMessage(ch subscription.ChanID, msg *messages.ChatMessage) error
}
