package messaging

import (
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

// handleChatMessage persists new direct messages, acknowledges the sender, and
// forwards the message to every online device of the recipient or to offline storage.
func (d *MessageHandlerImpl) handleChatMessage(c *gate.Info, m *messages.GlideMessage) error {
	msg := new(messages.ChatMessage)
	if !d.unmarshalData(c, m, msg) {
		return nil
	}
	msg.From = c.ID.UID()
	msg.To = m.To

	// Only an initial send with no server ID enters the initial-store path;
	// resend handling must not create a second stored copy.
	if msg.Mid == 0 && m.Action != messages.ActionChatMessageResend {
		err := d.store.StoreMessage(msg)
		if err != nil {
			logger.E("store chat message error %v", err)
			return err
		}
	}
	// Acknowledge every attempt after the storage decision so a client retry can
	// complete even when the original message was already processed.
	err := d.ackChatMessage(c, msg)
	if err != nil {
		logger.E("ack chat message error %v", err)
	}

	pushMsg := messages.NewMessage(0, messages.ActionChatMessage, msg)

	if !d.dispatchAllDevice(msg.To, pushMsg) {
		// receiver offline, send offline message, and ack message
		err := d.ackNotifyMessage(c, msg)
		if err != nil {
			logger.E("ack notify message error %v", err)
		}
		return d.dispatchOffline(c, msg)
	}
	return nil
}

func (d *MessageHandlerImpl) handleChatRecallMessage(c *gate.Info, msg *messages.GlideMessage) error {
	return d.handleChatMessage(c, msg)
}

func (d *MessageHandlerImpl) ackNotifyMessage(c *gate.Info, m *messages.ChatMessage) error {
	ackNotify := messages.AckNotify{
		CliMid: m.CliMid,
		Mid:    m.Mid,
		Seq:    m.Seq,
		From:   m.From,
	}
	msg := messages.NewMessage(0, messages.ActionAckNotify, &ackNotify)
	return d.def.GetClientInterface().EnqueueMessage(gate.NewID2(m.To), msg)
}

func (d *MessageHandlerImpl) ackChatMessage(c *gate.Info, msg *messages.ChatMessage) error {
	ackMsg := messages.AckMessage{
		CliMid: msg.CliMid,
		Mid:    msg.Mid,
		Seq:    msg.Seq,
		From:   msg.To,
	}
	ack := messages.NewMessage(0, messages.ActionAckMessage, &ackMsg)
	return d.def.GetClientInterface().EnqueueMessage(c.ID, ack)
}

// dispatchOffline persists a message whose recipient has no online device.
func (d *MessageHandlerImpl) dispatchOffline(c *gate.Info, message *messages.ChatMessage) error {
	logger.D("dispatch offline message %v %v", c.ID, message)
	err := d.store.StoreOffline(message)
	if err != nil {
		logger.E("store chat message error %v", err)
		return err
	}
	return nil
}

// dispatchOnline enqueues a direct message on the specified client connection.
func (d *MessageHandlerImpl) dispatchOnline(c *gate.Info, msg *messages.ChatMessage) error {
	receiverMsg := msg
	msg.From = c.ID.UID()
	dispatchMsg := messages.NewMessage(-1, messages.ActionChatMessage, receiverMsg)
	return d.def.GetClientInterface().EnqueueMessage(c.ID, dispatchMsg)
}

// userDispatcher is implemented by gateways with a per-user device registry.
// The fast path delivers to actual online devices in one sharded lookup instead
// of probing four hardcoded device IDs (three of which usually do not exist).
type userDispatcher interface {
	EnqueueMessageToUser(uid string, m *messages.GlideMessage) bool
}

func (d *MessageHandlerImpl) dispatchAllDevice(uid string, m *messages.GlideMessage) bool {
	if ud, ok := d.def.GetClientInterface().(userDispatcher); ok {
		return ud.EnqueueMessageToUser(uid, m)
	}
	return dispatch2AllDevice(d.def, uid, m)
}
