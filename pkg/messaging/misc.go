package messaging

import (
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/messages"
)

func (d *MessageHandlerImpl) handleHeartbeat(cInfo *gate.Info, msg *messages.GlideMessage) error {
	return nil
}

// handleAckRequest forwards a recipient's acknowledgement to all online devices
// of the original sender identified by ackMsg.To.
func (d *MessageHandlerImpl) handleAckRequest(c *gate.Info, msg *messages.GlideMessage) error {
	ackMsg := new(messages.AckRequest)
	if !d.unmarshalData(c, msg, ackMsg) {
		return nil
	}
	ackNotify := messages.NewMessage(0, messages.ActionAckNotify, ackMsg)

	// Notify the sender that the recipient acknowledged the message.
	d.dispatchAllDevice(ackMsg.To, ackNotify)
	return nil
}

func (d *MessageHandlerImpl) handleAckOffline(c *gate.Info, msg *messages.GlideMessage) error {
	if c.ID.IsTemp() {
		return nil
	}
	AckOfflineMessage(c.ID.UID())
	return nil
}
