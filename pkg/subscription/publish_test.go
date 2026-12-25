package subscription

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestIsUnknownMessageType(t *testing.T) {
	assert.True(t, IsUnknownMessageType(errUnknownMessageType))
	assert.True(t, IsUnknownMessageType(fmt.Errorf("publish: %w", errUnknownMessageType)))
	assert.False(t, IsUnknownMessageType(errors.New("other")))
	assert.False(t, IsUnknownMessageType(nil))
}

func TestPublishMessageGetChatMessageRejectsNil(t *testing.T) {
	var message *PublishMessage
	_, err := message.GetChatMessage()
	assert.ErrorIs(t, err, errInvalidMessage)

	_, err = (&PublishMessage{}).GetChatMessage()
	assert.ErrorIs(t, err, errInvalidMessage)
}
