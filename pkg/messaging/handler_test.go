package messaging

import (
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/store"
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestMessageHandler_InitDefaultHandler(t *testing.T) {

	handler, err := NewHandlerWithOptions(nil, &MessageHandlerOptions{
		MessageStore:           &store.IdleMessageStore{},
		DontInitDefaultHandler: true,
	})
	assert.NoError(t, err)

	registered := make(map[messages.Action]bool)
	handler.InitDefaultHandler(func(action messages.Action, fn HandlerFunc) HandlerFunc {
		t.Log(action)
		registered[action] = true
		return fn
	})

	assert.True(t, registered[messages.ActionChatMessage])
	assert.True(t, registered[messages.ActionChatMessageResend], "chat resend must use the chat message handler")
}
