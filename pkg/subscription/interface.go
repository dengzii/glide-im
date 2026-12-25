package subscription

import (
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
)

const (
	SubscriberSubscribe   int64 = 1
	SubscriberUnsubscribe       = 2
	SubscriberUpdate            = 5
)

const (
	ChanCreate int64 = 1
	ChanDelete       = 2
	ChanUpdate       = 3
)

// ChanID is a unique identifier for a channel.
type ChanID string

type SubscriberID string

// Update describes a legacy flag-based membership operation. Extra contains
// operation-specific data; Subscription uses *SubscriberOptions.
type Update struct {
	Flag int64
	ID   SubscriberID

	Extra interface{}
}

// ChannelUpdate describes a legacy flag-based channel operation.
type ChannelUpdate struct {
	Flag int64

	Extra interface{}
}

// ChannelMessageStore persists accepted channel chat messages. It is defined
// here rather than in pkg/store so the storage package can depend on channel
// types without creating an import cycle.
type ChannelMessageStore interface {
	StoreChannelMessage(ch ChanID, msg *messages.ChatMessage) error
}

// Publisher publishes messages to a channel.
type Publisher interface {
	PublishMessage(id ChanID, message *PublishMessage) error
}

// Interface is kept as an alias for compatibility. New code should use Publisher.
type Interface = Publisher

// SubscribeWrap is the imperative channel management API. The name is retained
// for compatibility; Subscription implements it directly without an adapter.
type SubscribeWrap interface {
	Subscribe(ch ChanID, id SubscriberID, extra interface{}) error
	UnSubscribe(ch ChanID, id SubscriberID) error
	UpdateSubscriber(ch ChanID, id SubscriberID, extra interface{}) error
	RemoveChannel(ch ChanID) error
	CreateChannel(ch ChanID, update *ChanInfo) error
	UpdateChannel(ch ChanID, update *ChanInfo) error
	Publish(ch ChanID, msg *PublishMessage) error
}

// Subscribe is a complete subscription service with lifecycle management.
type Subscribe interface {
	Publisher
	SubscribeWrap

	SetGateInterface(gate gate.DefaultGateway)
	Close() error
}
