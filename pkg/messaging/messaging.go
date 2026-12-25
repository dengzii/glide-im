package messaging

import (
	"errors"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/metrics"
	"github.com/glide-im/glide/pkg/subscription"
	"github.com/panjf2000/ants/v2"
)

// MessageHandler participates in the inbound message handler chain.
type MessageHandler interface {
	// Handle processes message and reports whether handling is complete.
	// Returning false passes the message to the next handler in the chain.
	Handle(h *MessageInterfaceImpl, cliInfo *gate.Info, message *messages.GlideMessage) bool
}

type Messaging interface {

	// Handle handles message from gate, the entry point for the messaging.
	Handle(clientInfo *gate.Info, msg *messages.GlideMessage) error

	AddHandler(i MessageHandler)

	SetSubscription(g subscription.Interface)

	SetGate(g gate.Gateway)
}

// MessageValidator checks an inbound message. The optional reply overrides the
// default error notification sent when validation fails.
type MessageValidator = func(msg *messages.GlideMessage) (error, *messages.GlideMessage)

// MessageValidationHandler runs validators in registration order and stops the
// handler chain at the first validation error.
type MessageValidationHandler struct {
	validators []MessageValidator
}

func NewMessageValidationHandler(validators ...MessageValidator) *MessageValidationHandler {
	return &MessageValidationHandler{
		validators: validators,
	}
}

func (m *MessageValidationHandler) Handle(h *MessageInterfaceImpl, cliInfo *gate.Info, message *messages.GlideMessage) bool {

	for _, v := range m.validators {
		err, reply := v(message)
		if err != nil {
			if reply == nil {
				reply = messages.NewMessage(message.GetSeq(), messages.ActionNotifyError, err.Error())
			}
			_ = h.GetClientInterface().EnqueueMessage(cliInfo.ID, reply)
			return true
		}
	}

	return false
}

// DefaultMessageValidator requires a recipient and an action.
func DefaultMessageValidator(msg *messages.GlideMessage) (error, *messages.GlideMessage) {
	if msg.To == "" {
		return errors.New("message.To is empty"), nil
	}
	if msg.Action == "" {
		return errors.New("message.Action is empty"), nil
	}
	return nil, nil
}

// HandlerFunc processes a message with a specific action.
type HandlerFunc func(cliInfo *gate.Info, message *messages.GlideMessage) error

// ActionHandler handles exactly one message action.
type ActionHandler struct {
	action messages.Action
	fn     HandlerFunc
}

func NewActionHandler(action messages.Action, fn HandlerFunc) *ActionHandler {
	return &ActionHandler{
		action: action,
		fn:     fn,
	}
}

func (a *ActionHandler) Handle(h *MessageInterfaceImpl, cliInfo *gate.Info, message *messages.GlideMessage) bool {
	if message.GetAction() == a.action {
		err := a.fn(cliInfo, message)
		if err != nil {
			h.OnHandleMessageError(cliInfo, message, err)
		}
		return true
	}
	return false
}

// ReplyHandlerFunc processes an action and returns the response to enqueue.
type ReplyHandlerFunc func(cliInfo *gate.Info, message *messages.GlideMessage) (*messages.GlideMessage, error)

// ActionWithReplyHandler handles one message action and enqueues the returned
// reply for the sender. Handler errors are reported through OnHandleMessageError.
type ActionWithReplyHandler struct {
	action messages.Action
	fn     ReplyHandlerFunc
}

func NewActionWithReplyHandler(action messages.Action, fn ReplyHandlerFunc) *ActionWithReplyHandler {
	return &ActionWithReplyHandler{
		action: action,
		fn:     fn,
	}
}

func (rh *ActionWithReplyHandler) Handle(h *MessageInterfaceImpl, cInfo *gate.Info, msg *messages.GlideMessage) bool {
	if msg.GetAction() == rh.action {
		r, err := rh.fn(cInfo, msg)
		if err != nil {
			h.OnHandleMessageError(cInfo, msg, err)
		}
		_ = h.GetClientInterface().EnqueueMessage(cInfo.ID, r)
		return true
	}
	return false
}

// Options configures handler error notifications and execution.
type Options struct {
	NotifyServerError     bool
	MaxMessageConcurrency int
	// DirectDispatch runs message handlers synchronously on the connection's
	// read goroutine instead of submitting to the worker pool. It removes two
	// goroutine wakeups and the pool lock per message (profiling showed ~35% of
	// server CPU in scheduler contention at high rates). Trade-off: a slow
	// handler (e.g. a blocking database store) stalls that connection's reads.
	// Enable only when handler latency is known to be small.
	DirectDispatch bool
}

func onMessageHandlerPanic(i interface{}) {
	logger.E("MessageInterfaceImpl panic: %v", i)
}

// MessageInterfaceImpl dispatches messages through an ordered handler chain.
// Internal lifecycle events run synchronously; other messages use either the
// worker pool or direct dispatch, depending on Options.
type MessageInterfaceImpl struct {
	// execPool isolates handlers from connection read loops. Its size is
	// configured by Options.MaxMessageConcurrency; it is nil in direct mode.
	execPool *ants.Pool

	// hc is the ordered message handler chain.
	hc *handlerChain

	subscription subscription.Interface
	gate         gate.Gateway

	// notifyOnSrvErr notify client on server error
	notifyOnSrvErr bool

	directDispatch bool
}

// NewDefaultImpl constructs a dispatcher. DirectDispatch avoids creating a
// worker pool; otherwise MaxMessageConcurrency configures the worker-pool size.
func NewDefaultImpl(options *Options) (*MessageInterfaceImpl, error) {

	ret := MessageInterfaceImpl{
		notifyOnSrvErr: options.NotifyServerError,
		hc:             &handlerChain{},
		directDispatch: options.DirectDispatch,
	}

	if ret.directDispatch {
		return &ret, nil
	}
	var err error
	ret.execPool, err = ants.NewPool(
		options.MaxMessageConcurrency,
		ants.WithNonblocking(true),
		ants.WithPanicHandler(onMessageHandlerPanic),
		ants.WithPreAlloc(false),
	)
	if err != nil {
		return nil, err
	}
	return &ret, nil
}

// Handle dispatches an inbound message. Client messages are assigned the
// connection's current user ID; internal lifecycle events retain their original sender.
// Submission to a full worker pool returns an error after notifying the client
// according to the configured error policy.
func (d *MessageInterfaceImpl) Handle(cInfo *gate.Info, msg *messages.GlideMessage) error {

	if !msg.GetAction().IsInternal() {
		msg.From = cInfo.ID.UID()
	}
	if logger.IsDebug() {
		logger.D("handle message: %s", msg)
	}
	handle := func() {
		started := time.Now()
		result := "panic"
		defer func() {
			metrics.ObserveHandler(msg.Action, result, time.Since(started))
		}()
		handled := d.hc.handle(d, cInfo, msg)
		if !handled {
			result = "unhandled"
			if !msg.GetAction().IsInternal() {
				r := messages.NewMessage(msg.GetSeq(), messages.ActionNotifyUnknownAction, msg.GetAction())
				_ = d.gate.EnqueueMessage(cInfo.ID, r)
			}
			logger.W("action is not handled: %s", msg.GetAction())
			return
		}
		result = "success"
	}
	// Connection lifecycle events must run in gateway notification order. Sending
	// them through the concurrent pool can let a delayed online overwrite a later
	// offline, leaving stale presence subscriptions behind.
	if msg.GetAction().IsInternal() {
		handle()
		return nil
	}
	if d.directDispatch {
		// Mirror the pool's panic isolation so a handler panic does not tear
		// down the connection's read loop.
		defer func() {
			if recovered := recover(); recovered != nil {
				onMessageHandlerPanic(recovered)
			}
		}()
		handle()
		return nil
	}
	err := d.execPool.Submit(handle)
	if err != nil {
		metrics.WorkerPoolRejected()
		d.OnHandleMessageError(cInfo, msg, err)
		return err
	}
	return nil
}

func (d *MessageInterfaceImpl) AddHandler(i MessageHandler) {
	d.hc.add(i)
}

func (d *MessageInterfaceImpl) SetGate(g gate.Gateway) {
	d.gate = g
}

func (d *MessageInterfaceImpl) SetSubscription(g subscription.Interface) {
	d.subscription = g
}

func (d *MessageInterfaceImpl) SetNotifyErrorOnServer(enable bool) {
	d.notifyOnSrvErr = enable
}

func (d *MessageInterfaceImpl) GetClientInterface() gate.Gateway {
	return d.gate
}

func (d *MessageInterfaceImpl) GetGroupInterface() subscription.Interface {
	return d.subscription
}

func (d *MessageInterfaceImpl) OnHandleMessageError(cInfo *gate.Info, msg *messages.GlideMessage, err error) {
	metrics.HandlerError(msg.Action)
	if d.notifyOnSrvErr {
		_ = d.gate.EnqueueMessage(cInfo.ID, messages.NewMessage(-1, messages.ActionNotifyError, err.Error()))
	}
}

// handlerChain is a chain of MessageHandlers.
type handlerChain struct {
	h    MessageHandler
	next *handlerChain
}

func (hc *handlerChain) add(i MessageHandler) {
	if hc.next == nil {
		hc.next = &handlerChain{
			h: i,
		}
	} else {
		hc.next.add(i)
	}
}

func (hc handlerChain) handle(h2 *MessageInterfaceImpl, cliInfo *gate.Info, message *messages.GlideMessage) bool {
	if hc.h != nil && hc.h.Handle(h2, cliInfo, message) {
		return true
	}
	if hc.next != nil {
		return hc.next.handle(h2, cliInfo, message)
	}
	return false
}
