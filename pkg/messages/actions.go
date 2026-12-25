package messages

import "strings"

// Action is the type of action that is being performed.
type Action string

const (
	ActionHello               Action = "hello"
	ActionHeartbeat                  = "heartbeat"
	ActionNotifyUnknownAction        = "notify.unknown.action"

	ActionChatMessage       = "message.chat"
	ActionChatMessageResend = "message.chat.resend"
	ActionGroupMessage      = "message.group"
	ActionGroupNotify       = "message.group.notify"
	ActionClientCustom      = "message.cli"

	ActionAuthenticate          = "authenticate"
	ActionNotifyError           = "notify.error"
	ActionNotifySuccess         = "notify.success"
	ActionNotifyKickOut         = "notify.kickout"
	ActionNotifyForbidden       = "notify.forbidden"
	ActionNotifyUnauthenticated = "notify.unauthenticated"
	ActionNotifyUserState       = "notify.state"

	ActionAckRequest  = "ack.request"
	ActionAckGroupMsg = "ack.group.msg"
	ActionAckMessage  = "ack.message"
	ActionAckNotify   = "ack.notify"
	AckOffline        = "ack.offline"

	ActionApiGroupMembers = "api.group.members"
	ActionApiSubUserState = "api.state.sub"
	ActionApiFailed       = "api.failed"
	ActionApiSuccess      = "api.success"

	ActionInternalOnline  = "internal.online"
	ActionInternalOffline = "internal.offline"
)

// IsInternal reports whether the action is a gateway-generated lifecycle event
// rather than a client-originated request.
func (a Action) IsInternal() bool {
	return strings.HasPrefix(string(a), "internal.")
}
