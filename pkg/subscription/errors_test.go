package subscription

// Short aliases keep white-box tests readable. Production callers use the
// exported sentinel errors from errors.go.
var (
	errNotMemberOfChannel     = ErrNotMemberOfChannel
	errPermissionDeniedWrite  = ErrPermissionDeniedWrite
	errChannelMuted           = ErrChannelMuted
	errChannelBlocked         = ErrChannelBlocked
	errInvalidTicket          = ErrInvalidTicket
	errInvalidSubscriberOpts  = ErrInvalidSubscriberOpts
	errInvalidMessage         = ErrInvalidMessage
	errUnknownMessageType     = ErrUnknownMessageType
	errNotifyQueueFull        = ErrNotifyQueueFull
	errMessageQueueFull       = ErrMessageQueueFull
	errInvalidSequenceSegment = ErrInvalidSequenceSegment
	errChannelIDMismatch      = ErrChannelIDMismatch
)
