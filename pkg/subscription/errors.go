package subscription

import "errors"

var (
	ErrUnknownFlag            = errors.New("unknown flag")
	ErrSubscriptionClosed     = errors.New("subscription is closed")
	ErrChanNotExist           = errors.New("channel does not exist")
	ErrChanAlreadyExists      = errors.New("channel already exists")
	ErrChanClosed             = errors.New("subscribe channel is closed")
	ErrNotSubscribed          = errors.New("not subscribed")
	ErrNotMemberOfChannel     = errors.New("not member of channel")
	ErrPermissionDeniedWrite  = errors.New("permission denied: write")
	ErrChannelMuted           = errors.New("channel is muted")
	ErrChannelBlocked         = errors.New("channel is blocked")
	ErrInvalidTicket          = errors.New("invalid ticket")
	ErrInvalidSubscriberOpts  = errors.New("invalid subscriber options")
	ErrInvalidChannelInfo     = errors.New("invalid channel info")
	ErrInvalidMessage         = errors.New("invalid publish message")
	ErrUnknownMessageType     = errors.New("unknown message type")
	ErrNotifyQueueFull        = errors.New("notify message queue is full")
	ErrMessageQueueFull       = errors.New("channel message queue is full")
	ErrInvalidSequenceSegment = errors.New("invalid channel sequence segment")
	ErrChannelIDMismatch      = errors.New("channel ID does not match channel info")
)
