package subscription

import (
	"crypto/md5"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glide-im/glide/pkg/gate"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/metrics"
)

const (
	DefaultChannelQueueCapacity = 100
	messageQueueTimeout         = 10 * time.Second
)

// ChannelOptions configures per-channel queueing. Zero values select defaults.
type ChannelOptions struct {
	QueueCapacity    int
	QueueIdleTimeout time.Duration
}

func (options ChannelOptions) withDefaults() (ChannelOptions, error) {
	if options.QueueCapacity < 0 {
		return ChannelOptions{}, errors.New("channel queue capacity cannot be negative")
	}
	if options.QueueIdleTimeout < 0 {
		return ChannelOptions{}, errors.New("channel queue idle timeout cannot be negative")
	}
	if options.QueueCapacity == 0 {
		options.QueueCapacity = DefaultChannelQueueCapacity
	}
	if options.QueueIdleTimeout == 0 {
		options.QueueIdleTimeout = messageQueueTimeout
	}
	return options, nil
}

// ChannelSequenceStore reserves monotonically increasing sequence numbers for channels.
type ChannelSequenceStore interface {
	// NextSegmentSequence reserves a sequence segment and returns its starting
	// sequence and length. Reserved segments for a channel must not overlap.
	NextSegmentSequence(id ChanID, info ChanInfo) (int64, int64, error)
}

// SubscriberOptions controls subscriber permissions and notification behavior.
// Ticket authenticates subscription and permission updates when the channel has
// a non-empty secret.
type SubscriberOptions struct {
	Perm   Permission `json:"perm"`
	Ticket string     `json:"ticket,omitempty"`
	// Quiet suppresses the online/offline and member-list notifications that
	// Subscribe/Unsubscribe normally push to the channel.
	Quiet bool `json:"quiet"`
}

func getSubscriberOptions(extra interface{}) (*SubscriberOptions, error) {
	options, ok := extra.(*SubscriberOptions)
	if !ok || options == nil {
		return nil, fmt.Errorf("%w: expected *SubscriberOptions, got %T", ErrInvalidSubscriberOpts, extra)
	}
	return options, nil
}

type subscriberInfo struct {
	// perm is atomic because fan-out reads permissions while membership updates
	// may replace them concurrently.
	perm  int64
	quiet bool
}

func (i *subscriberInfo) permission() Permission {
	return Permission(atomic.LoadInt64(&i.perm))
}

func (i *subscriberInfo) canRead() bool {
	return i.permission().allows(MaskPermRead)
}

func (i *subscriberInfo) canWrite() bool {
	return i.permission().allows(MaskPermWrite)
}

func (i *subscriberInfo) isSystem() bool {
	return i.permission().allows(MaskPermSystem)
}

func (i *subscriberInfo) isAdmin() bool {
	return i.permission().allows(MaskPermAdmin)
}

func (i *subscriberInfo) update(options *SubscriberOptions) {
	atomic.StoreInt64(&i.perm, int64(options.Perm))
	i.quiet = options.Quiet
}

func newSubscriberInfo(options *SubscriberOptions) *subscriberInfo {
	if options == nil {
		return &subscriberInfo{}
	}
	return &subscriberInfo{perm: int64(options.Perm), quiet: options.Quiet}
}

var _ Channel = (*MemoryChannel)(nil)

// MemoryChannel owns subscriber state and serializes asynchronous fan-out
// through a bounded queue. Chat messages reserve capacity before persistence.
type MemoryChannel struct {
	id ChanID

	// publishMu keeps chat sequence assignment, persistence, and queue insertion
	// in the same order. seqMu protects segment switches themselves.
	publishMu sync.Mutex
	seqMu     sync.Mutex
	seq       int64
	seqRemain int64

	messages chan *PublishMessage
	slots    chan struct{}
	// queueMu protects queue lifecycle. acceptedWG covers reservations through
	// persistence and insertion; queueWG covers only asynchronous fan-out.
	queueMu          sync.Mutex
	queueRunning     bool
	queueClosed      bool
	done             chan struct{}
	doneOnce         sync.Once
	acceptedWG       sync.WaitGroup
	queueWG          sync.WaitGroup
	queueIdleTimeout time.Duration

	mu          sync.RWMutex
	subscribers map[SubscriberID]*subscriberInfo
	info        *ChanInfo
	gate        gate.DefaultGateway

	// These buffers belong to the sole fan-out worker and are reused between
	// messages. They are never accessed by publishers.
	deliveryTargets []SubscriberID
	targetSet       map[SubscriberID]struct{}

	store    ChannelMessageStore
	seqStore ChannelSequenceStore
}

func NewChannel(chanID ChanID, gateway gate.DefaultGateway,
	msgStore ChannelMessageStore, seqStore ChannelSequenceStore) (*MemoryChannel, error) {
	return NewChannelWithOptions(chanID, gateway, msgStore, seqStore, ChannelOptions{})
}

func NewChannelWithOptions(chanID ChanID, gateway gate.DefaultGateway,
	msgStore ChannelMessageStore, seqStore ChannelSequenceStore, options ChannelOptions) (*MemoryChannel, error) {
	if gateway == nil {
		return nil, errors.New("channel gate is nil")
	}
	if msgStore == nil {
		return nil, errors.New("channel message store is nil")
	}
	if seqStore == nil {
		return nil, errors.New("channel sequence store is nil")
	}
	options, err := options.withDefaults()
	if err != nil {
		return nil, err
	}

	return &MemoryChannel{
		id:               chanID,
		messages:         make(chan *PublishMessage, options.QueueCapacity),
		slots:            make(chan struct{}, options.QueueCapacity),
		done:             make(chan struct{}),
		queueIdleTimeout: options.QueueIdleTimeout,
		subscribers:      make(map[SubscriberID]*subscriberInfo),
		info:             &ChanInfo{ID: chanID},
		store:            msgStore,
		seqStore:         seqStore,
		gate:             gateway,
	}, nil
}

func (g *MemoryChannel) setGate(gateway gate.DefaultGateway) {
	if gateway == nil {
		return
	}
	g.mu.Lock()
	g.gate = gateway
	g.mu.Unlock()
}

// replaceInfo applies complete creation-time metadata.
func (g *MemoryChannel) replaceInfo(info *ChanInfo) error {
	if info == nil {
		return nil
	}
	if info.ID != "" && info.ID != g.id {
		return fmt.Errorf("%w: %q != %q", ErrChannelIDMismatch, info.ID, g.id)
	}

	g.mu.Lock()
	if g.info.Closed {
		g.mu.Unlock()
		return ErrChanClosed
	}
	g.info.Type = info.Type
	g.info.Muted = info.Muted
	g.info.Blocked = info.Blocked
	g.info.Closed = info.Closed
	g.info.Secret = info.Secret
	g.info.Parent = cloneChanID(info.Parent)
	g.info.Child = append([]ChanID(nil), info.Child...)
	g.mu.Unlock()

	if info.Closed {
		return g.Close()
	}
	return nil
}

// Update preserves omitted metadata for compatibility. Empty Secret, unknown
// Type, nil Parent, and nil Child leave existing values unchanged. Use
// ApplyPatch to explicitly clear those fields.
func (g *MemoryChannel) Update(update *ChanInfo) error {
	if update == nil {
		return nil
	}
	if update.ID != "" && update.ID != g.id {
		return fmt.Errorf("%w: %q != %q", ErrChannelIDMismatch, update.ID, g.id)
	}
	patch := ChannelPatch{
		Muted:   &update.Muted,
		Blocked: &update.Blocked,
	}
	if update.Type != ChanTypeUnknown {
		patch.Type = &update.Type
	}
	if update.Secret != "" {
		patch.Secret = &update.Secret
	}
	if update.Parent != nil {
		patch.Parent = update.Parent
	}
	if update.Child != nil {
		patch.Child = update.Child
		patch.UpdateChild = true
	}
	if update.Closed {
		patch.Closed = &update.Closed
	}
	return g.ApplyPatch(patch)
}

// ApplyPatch updates only explicitly supplied fields.
func (g *MemoryChannel) ApplyPatch(patch ChannelPatch) error {
	g.mu.Lock()
	if g.info.Closed {
		g.mu.Unlock()
		return ErrChanClosed
	}
	if patch.Type != nil {
		g.info.Type = *patch.Type
	}
	if patch.Muted != nil {
		g.info.Muted = *patch.Muted
	}
	if patch.Blocked != nil {
		g.info.Blocked = *patch.Blocked
	}
	if patch.Secret != nil {
		g.info.Secret = *patch.Secret
	}
	if patch.ClearParent {
		g.info.Parent = nil
	} else if patch.Parent != nil {
		g.info.Parent = cloneChanID(patch.Parent)
	}
	if patch.UpdateChild {
		g.info.Child = append([]ChanID(nil), patch.Child...)
	}
	closeChannel := patch.Closed != nil && *patch.Closed
	if closeChannel {
		g.info.Closed = true
	}
	g.mu.Unlock()

	if closeChannel {
		return g.Close()
	}
	return nil
}

func cloneChanID(id *ChanID) *ChanID {
	if id == nil {
		return nil
	}
	copy := *id
	return &copy
}

func (g *MemoryChannel) GetSubscribers() []string {
	g.mu.RLock()
	result := make([]string, 0, len(g.subscribers))
	for id := range g.subscribers {
		result = append(result, string(id))
	}
	g.mu.RUnlock()
	sort.Strings(result)
	return result
}

func (g *MemoryChannel) Subscribe(id SubscriberID, extra interface{}) error {
	return g.subscribe(id, extra, true)
}

func (g *MemoryChannel) UpdateSubscriber(id SubscriberID, extra interface{}) error {
	return g.subscribe(id, extra, false)
}

func (g *MemoryChannel) subscribe(id SubscriberID, extra interface{}, create bool) error {
	options, err := getSubscriberOptions(extra)
	if err != nil {
		return err
	}

	g.mu.Lock()
	if g.info.Closed {
		g.mu.Unlock()
		return ErrChanClosed
	}
	if g.info.Blocked {
		g.mu.Unlock()
		return ErrChannelBlocked
	}
	if err := validateSubscriberTicket(id, options, g.info.Secret); err != nil {
		g.mu.Unlock()
		return err
	}

	subscriber, exists := g.subscribers[id]
	if exists {
		subscriber.update(options)
		g.mu.Unlock()
		return nil
	}
	if !create {
		g.mu.Unlock()
		return ErrNotSubscribed
	}
	g.subscribers[id] = newSubscriberInfo(options)
	g.mu.Unlock()

	if logger.IsDebug() {
		logger.D("subscriber %s subscribe channel %s", id, g.id)
	}
	if options.Quiet {
		return nil
	}

	// Membership is already committed. Notification delivery is deliberately
	// best-effort so callers do not retry an operation whose state changed.
	onlineErr := g.pushNotify(nil, NotifyTypeOnline, struct {
		UID string `json:"uid"`
	}{UID: string(id)})
	body := struct {
		Members []string `json:"members"`
	}{Members: g.GetSubscribers()}
	membersErr := g.pushNotify([]SubscriberID{id}, NotifyOnlineMembers, body)
	if err := errors.Join(onlineErr, membersErr); err != nil {
		metrics.ChannelNotificationFailed()
		logger.W("channel %s membership notification for %s failed: %v", g.id, id, err)
	}
	return nil
}

func validateSubscriberTicket(id SubscriberID, options *SubscriberOptions, secret string) error {
	if secret == "" {
		return nil
	}
	if options.Ticket == "" {
		return ErrInvalidTicket
	}
	content := fmt.Sprintf("%d_%s_%s", options.Perm, id, secret)
	expected := fmt.Sprintf("%x", md5.Sum([]byte(content)))
	if expected != options.Ticket {
		return ErrInvalidTicket
	}
	return nil
}

func (g *MemoryChannel) Unsubscribe(id SubscriberID) error {
	g.mu.Lock()
	info, ok := g.subscribers[id]
	if ok {
		delete(g.subscribers, id)
	}
	g.mu.Unlock()
	if !ok {
		return ErrNotSubscribed
	}

	if logger.IsDebug() {
		logger.D("subscriber %s unsubscribe channel %s", id, g.id)
	}
	if info.quiet {
		return nil
	}
	if err := g.pushNotify(nil, NotifyTypeOffline, struct {
		UID string `json:"uid"`
	}{UID: string(id)}); err != nil {
		metrics.ChannelNotificationFailed()
		logger.W("channel %s offline notification for %s failed: %v", g.id, id, err)
	}
	return nil
}

func (g *MemoryChannel) Publish(message *PublishMessage) error {
	if message == nil {
		return fmt.Errorf("%w: expected *PublishMessage, got %T", ErrInvalidMessage, message)
	}
	if message.Message == nil {
		return fmt.Errorf("%w: transport message is nil", ErrInvalidMessage)
	}
	if !isValidMessageType(message.Type) {
		return ErrUnknownMessageType
	}

	g.mu.RLock()
	if g.info.Closed {
		g.mu.RUnlock()
		return ErrChanClosed
	}
	subscriber, exists := g.subscribers[message.From]
	muted, blocked := g.info.Muted, g.info.Blocked
	g.mu.RUnlock()

	if !exists {
		return ErrNotMemberOfChannel
	}
	if !subscriber.canWrite() {
		return ErrPermissionDeniedWrite
	}
	if muted && !subscriber.isSystem() && !subscriber.isAdmin() {
		return ErrChannelMuted
	}
	if blocked && !subscriber.isSystem() {
		return ErrChannelBlocked
	}

	switch message.Type {
	case TypeNotify, TypeSystem:
		return g.enqueueNotify(message)
	case TypeMessage:
		return g.enqueue(message)
	default:
		return ErrUnknownMessageType
	}
}

// Close prevents new reservations, waits for in-flight persistence and queue
// insertion, then wakes workers and drains every accepted message.
func (g *MemoryChannel) Close() error {
	g.mu.Lock()
	g.info.Closed = true
	g.mu.Unlock()

	g.queueMu.Lock()
	g.queueClosed = true
	g.queueMu.Unlock()

	g.acceptedWG.Wait()
	g.doneOnce.Do(func() { close(g.done) })
	g.queueWG.Wait()

	g.mu.Lock()
	g.subscribers = make(map[SubscriberID]*subscriberInfo)
	g.mu.Unlock()
	return nil
}

func (g *MemoryChannel) pushNotify(to []SubscriberID, typ int, content interface{}) error {
	notify := &PublishMessage{
		Message: messages.NewMessage(0, messages.ActionGroupNotify, NotifyMessage{
			From: "system",
			Type: typ,
			Body: content,
		}),
		To: to,
	}
	notify.Message.To = string(g.id)
	return g.enqueueNotify(notify)
}

func (g *MemoryChannel) enqueueNotify(message *PublishMessage) error {
	if err := g.reserve(ErrNotifyQueueFull); err != nil {
		return err
	}
	g.enqueueReserved(clonePublishMessage(message))
	return nil
}

// enqueue reserves capacity before assigning a sequence or writing to the store.
// A queue-full or closed result therefore has no persistence side effect.
func (g *MemoryChannel) enqueue(message *PublishMessage) error {
	chatMessage, err := message.GetChatMessage()
	if err != nil {
		return fmt.Errorf("deserialize channel message: %w", err)
	}

	g.publishMu.Lock()
	defer g.publishMu.Unlock()

	if err := g.reserve(ErrMessageQueueFull); err != nil {
		return err
	}
	owned := clonePublishMessage(message)
	owned.Seq, err = g.nextSeq()
	if err != nil {
		g.abortReservation()
		return err
	}
	chatMessage.Seq = owned.Seq
	owned.Message.Data = messages.NewData(chatMessage)

	if err := g.store.StoreChannelMessage(g.id, chatMessage); err != nil {
		g.abortReservation()
		metrics.ChannelPublishResult("store_error")
		return fmt.Errorf("store channel message: %w", err)
	}
	g.enqueueReserved(owned)
	return nil
}

func (g *MemoryChannel) reserve(queueFullError error) error {
	g.queueMu.Lock()
	defer g.queueMu.Unlock()

	if g.queueClosed {
		metrics.ChannelPublishResult("closed")
		return ErrChanClosed
	}
	g.acceptedWG.Add(1)
	select {
	case g.slots <- struct{}{}:
		metrics.ChannelQueueReserved()
		return nil
	default:
		g.acceptedWG.Done()
		metrics.ChannelPublishResult("full")
		return queueFullError
	}
}

// abortReservation releases both the slot and the in-flight publication when
// sequence allocation or persistence fails before queue insertion.
func (g *MemoryChannel) abortReservation() {
	g.releaseSlot()
	g.acceptedWG.Done()
}

// enqueueReserved cannot block: every reservation owns one slot in an equally
// sized messages channel. Worker startup happens before acceptedWG.Done so Close
// can safely transition from waiting for publishers to waiting for workers.
func (g *MemoryChannel) enqueueReserved(message *PublishMessage) {
	g.messages <- message
	g.queueMu.Lock()
	if !g.queueRunning {
		g.queueRunning = true
		g.queueWG.Add(1)
		go g.runMessageQueue()
	}
	g.queueMu.Unlock()
	g.acceptedWG.Done()
	metrics.ChannelPublishResult("accepted")
}

func (g *MemoryChannel) releaseSlot() {
	<-g.slots
	metrics.ChannelQueueReleased()
}

func (g *MemoryChannel) runMessageQueue() {
	defer g.queueWG.Done()

	timer := time.NewTimer(g.queueIdleTimeout)
	defer timer.Stop()
	for {
		select {
		case message := <-g.messages:
			g.push(message)
			g.releaseSlot()
			resetTimer(timer, g.queueIdleTimeout)
		case <-timer.C:
			g.queueMu.Lock()
			if len(g.messages) == 0 {
				g.queueRunning = false
				g.queueMu.Unlock()
				return
			}
			g.queueMu.Unlock()
			resetTimer(timer, g.queueIdleTimeout)
		case <-g.done:
			g.drainMessages()
			return
		}
	}
}

func resetTimer(timer *time.Timer, timeout time.Duration) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(timeout)
}

func (g *MemoryChannel) drainMessages() {
	for {
		select {
		case message := <-g.messages:
			g.push(message)
			g.releaseSlot()
		default:
			return
		}
	}
}

func (g *MemoryChannel) push(message *PublishMessage) {
	if message == nil {
		return
	}
	if logger.IsDebug() {
		logger.D("chan %s push message: %v", g.id, message.Message)
	}

	g.mu.RLock()
	targets := g.deliveryTargets[:0]
	if len(message.To) == 0 {
		for subscriberID, info := range g.subscribers {
			if info.canRead() {
				targets = append(targets, subscriberID)
			}
		}
	} else {
		if g.targetSet == nil {
			g.targetSet = make(map[SubscriberID]struct{}, len(message.To))
		} else {
			clear(g.targetSet)
		}
		// Directed messages inspect only their targets instead of scanning the
		// entire channel. The reused set preserves duplicate suppression.
		for _, subscriberID := range message.To {
			if _, duplicate := g.targetSet[subscriberID]; duplicate {
				continue
			}
			g.targetSet[subscriberID] = struct{}{}
			if info, exists := g.subscribers[subscriberID]; exists && info.canRead() {
				targets = append(targets, subscriberID)
			}
		}
	}
	g.deliveryTargets = targets
	gateway := g.gate
	g.mu.RUnlock()

	for _, subscriberID := range targets {
		if gateway.EnqueueMessageToUser(string(subscriberID), message.Message) {
			metrics.ChannelDeliveryResult("success")
			continue
		}
		// Persistent channel membership is retained when a UID has no online
		// devices. Its lifecycle event owns dynamic member removal.
		metrics.ChannelDeliveryResult("undelivered")
		if logger.IsDebug() {
			logger.D("chan %s no device accepted message for subscriber %s", g.id, subscriberID)
		}
	}
}

// nextSeq returns the next channel sequence. Allocation is lazy: channels that
// never publish chat messages never reserve a sequence segment.
func (g *MemoryChannel) nextSeq() (int64, error) {
	g.seqMu.Lock()
	defer g.seqMu.Unlock()

	if g.seqRemain == 0 {
		if err := g.loadSeqLocked(); err != nil {
			return 0, err
		}
	}
	g.seq++
	g.seqRemain--
	return g.seq, nil
}

func (g *MemoryChannel) loadSeqLocked() error {
	g.mu.RLock()
	info := ChanInfo{ID: g.id, Type: g.info.Type}
	g.mu.RUnlock()

	seq, length, err := g.seqStore.NextSegmentSequence(g.id, info)
	if err != nil {
		return err
	}
	if length <= 0 {
		return fmt.Errorf("%w: length=%d", ErrInvalidSequenceSegment, length)
	}
	g.seq = seq
	g.seqRemain = length
	return nil
}
