package messaging

import (
	"github.com/glide-im/glide/config"
	"github.com/glide-im/glide/internal/world_channel"
	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
)

func (d *MessageHandlerImpl) handleInternalOffline(c *gate.Info, m *messages.GlideMessage) error {
	d.userState.onUserOffline(c.ID)
	safeWorldChannelEvent(func() {
		world_channel.OnUserOffline(c.ID)
	})
	return nil
}

func (d *MessageHandlerImpl) handleInternalOnline(c *gate.Info, m *messages.GlideMessage) error {
	d.userState.onUserOnline(c.ID)
	safeWorldChannelEvent(func() {
		world_channel.OnUserOnline(c.ID)
	})
	if config.Common != nil && config.Common.StoreOfflineMessage {
		// message_handler.PushOfflineMessage(h, cliInfo.ID.UID())
	}
	return nil
}

// World-channel delivery now runs on the gateway lifecycle path so online and
// offline transitions stay ordered. Keep a recovery boundary to prevent an
// optional presence notification from breaking connection management.
func safeWorldChannelEvent(event func()) {
	defer func() {
		if recovered := recover(); recovered != nil {
			logger.E("world channel event panic: %v", recovered)
		}
	}()
	event()
}
