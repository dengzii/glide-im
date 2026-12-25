package store

import (
	"github.com/glide-im/glide/pkg/messages"
)

var _ MessageStore = &IdleMessageStore{}

// IdleMessageStore discards all messages. It is useful when persistence is disabled.
type IdleMessageStore struct {
}

func (i *IdleMessageStore) StoreOffline(message *messages.ChatMessage) error {
	return nil
}

func (i *IdleMessageStore) StoreMessage(*messages.ChatMessage) error {
	return nil
}
