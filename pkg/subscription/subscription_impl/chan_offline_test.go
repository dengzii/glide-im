package subscription_impl

import (
	"testing"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
)

type offlineConnectionGate struct {
	mockGate
}

func (offlineConnectionGate) EnqueueMessage(gate.ID, *messages.GlideMessage) error {
	return gate.ErrClientNotExist
}

func (offlineConnectionGate) EnqueueMessageToUser(string, *messages.GlideMessage) bool {
	return false
}

func TestChannelPushSkipsOfflineConnectionWithoutRemovingMember(t *testing.T) {
	channel, err := NewChannel("test", offlineConnectionGate{}, &mockStore{}, &mockSeqStore{})
	if err != nil {
		t.Fatal(err)
	}
	channel.subscribers["900891"] = NewSubscriberInfo(normalOpts)
	channel.push(&PublishMessage{
		Message: messages.NewMessage(0, messages.ActionGroupNotify, nil),
	})
	if _, exists := channel.subscribers["900891"]; !exists {
		t.Fatal("persistent channel member was removed because its connection was offline")
	}
}
