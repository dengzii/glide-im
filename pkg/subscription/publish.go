package subscription

import (
	"errors"
	"fmt"

	"github.com/glide-im/glide/pkg/messages"
)

// MessageType identifies the channel handling applied to a publish envelope.
type MessageType int

const (
	typeUnknown MessageType = iota

	// TypeNotify is the notification message type.
	TypeNotify

	// TypeMessage is the chat message type.
	TypeMessage

	// TypeSystem is the system message type.
	TypeSystem
)

// PublishMessage is a channel delivery envelope. Publish clones the envelope and
// transport header before assigning Seq, so caller-owned values are not mutated.
type PublishMessage struct {
	// From is the publisher's subscriber ID.
	From SubscriberID `json:"from"`
	// To restricts delivery to these subscribers; nil or empty means all subscribers.
	To  []SubscriberID `json:"to,omitempty"`
	Seq int64          `json:"seq,omitempty"`
	// Type selects notification, chat, or system message handling.
	Type    MessageType            `json:"type"`
	Message *messages.GlideMessage `json:"message"`
}

func (p *PublishMessage) GetChatMessage() (*messages.ChatMessage, error) {
	if p == nil || p.Message == nil {
		return nil, fmt.Errorf("%w: transport message is nil", ErrInvalidMessage)
	}
	chatMessage := &messages.ChatMessage{}
	if err := p.Message.Data.Deserialize(chatMessage); err != nil {
		return nil, err
	}
	return chatMessage, nil
}

func clonePublishMessage(message *PublishMessage) *PublishMessage {
	clone := *message
	clone.To = append([]SubscriberID(nil), message.To...)
	if message.Message != nil {
		transport := *message.Message
		if message.Message.Data != nil {
			data := *message.Message.Data
			transport.Data = &data
		}
		if message.Message.Extra != nil {
			transport.Extra = make(map[string]string, len(message.Message.Extra))
			for key, value := range message.Message.Extra {
				transport.Extra[key] = value
			}
		}
		clone.Message = &transport
	}
	return &clone
}

func IsUnknownMessageType(err error) bool {
	return errors.Is(err, ErrUnknownMessageType)
}

func isValidMessageType(messageType MessageType) bool {
	return messageType > typeUnknown && messageType <= TypeSystem
}
