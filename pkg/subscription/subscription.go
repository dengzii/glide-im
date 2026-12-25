package subscription

import (
	"errors"
	"fmt"
	"sync"

	"github.com/glide-im/glide/pkg/gate"
)

// Options configures a Subscription. Gateway and both stores are required by
// NewSubscriptionWithOptions.
type Options struct {
	Gateway       gate.DefaultGateway
	MessageStore  ChannelMessageStore
	SequenceStore ChannelSequenceStore
	Channel       ChannelOptions
}

// Subscription is an in-memory channel registry. Registry locks protect only
// the channel map; persistence and fan-out never run under those locks.
type Subscription struct {
	mu            sync.RWMutex
	channels      map[ChanID]*MemoryChannel
	store         ChannelMessageStore
	seqStore      ChannelSequenceStore
	gate          gate.DefaultGateway
	channelOption ChannelOptions
	closed        bool
}

var _ Subscribe = (*Subscription)(nil)

// NewSubscription retains the legacy two-stage initialization contract. Call
// SetGateInterface before CreateChannel. New code should prefer
// NewSubscriptionWithOptions.
func NewSubscription(store ChannelMessageStore, seqStore ChannelSequenceStore) *Subscription {
	options, _ := (ChannelOptions{}).withDefaults()
	return &Subscription{
		channels:      make(map[ChanID]*MemoryChannel),
		store:         store,
		seqStore:      seqStore,
		channelOption: options,
	}
}

func NewSubscriptionWithOptions(options Options) (*Subscription, error) {
	if options.Gateway == nil {
		return nil, errors.New("subscription gate is nil")
	}
	if options.MessageStore == nil {
		return nil, errors.New("subscription message store is nil")
	}
	if options.SequenceStore == nil {
		return nil, errors.New("subscription sequence store is nil")
	}
	channelOptions, err := options.Channel.withDefaults()
	if err != nil {
		return nil, err
	}
	return &Subscription{
		channels:      make(map[ChanID]*MemoryChannel),
		store:         options.MessageStore,
		seqStore:      options.SequenceStore,
		gate:          options.Gateway,
		channelOption: channelOptions,
	}, nil
}

// SetGateInterface updates the gateway used by both existing and future
// channels. Nil gateways are ignored.
func (s *Subscription) SetGateInterface(gateway gate.DefaultGateway) {
	if gateway == nil {
		return
	}
	s.mu.Lock()
	s.gate = gateway
	channels := make([]*MemoryChannel, 0, len(s.channels))
	for _, channel := range s.channels {
		channels = append(channels, channel)
	}
	s.mu.Unlock()

	for _, channel := range channels {
		channel.setGate(gateway)
	}
}

func (s *Subscription) channel(id ChanID) (*MemoryChannel, error) {
	s.mu.RLock()
	channel, ok := s.channels[id]
	s.mu.RUnlock()
	if !ok {
		return nil, ErrChanNotExist
	}
	return channel, nil
}

func (s *Subscription) Subscribe(ch ChanID, id SubscriberID, extra interface{}) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.Subscribe(id, extra)
}

func (s *Subscription) UnSubscribe(ch ChanID, id SubscriberID) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.Unsubscribe(id)
}

func (s *Subscription) UpdateSubscriber(ch ChanID, id SubscriberID, extra interface{}) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.UpdateSubscriber(id, extra)
}

func (s *Subscription) RemoveChannel(ch ChanID) error {
	s.mu.Lock()
	channel, ok := s.channels[ch]
	if ok {
		delete(s.channels, ch)
	}
	s.mu.Unlock()
	if !ok {
		return ErrChanNotExist
	}
	return channel.Close()
}

func (s *Subscription) CreateChannel(ch ChanID, update *ChanInfo) error {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrSubscriptionClosed
	}
	if _, exists := s.channels[ch]; exists {
		s.mu.RUnlock()
		return ErrChanAlreadyExists
	}
	gateway := s.gate
	options := s.channelOption
	s.mu.RUnlock()

	channel, err := NewChannelWithOptions(ch, gateway, s.store, s.seqStore, options)
	if err != nil {
		return err
	}
	if err := channel.replaceInfo(update); err != nil {
		_ = channel.Close()
		return err
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = channel.Close()
		return ErrSubscriptionClosed
	}
	if _, exists := s.channels[ch]; exists {
		s.mu.Unlock()
		_ = channel.Close()
		return ErrChanAlreadyExists
	}
	// Use the latest gateway at insertion, closing the race with SetGateInterface.
	channel.setGate(s.gate)
	s.channels[ch] = channel
	s.mu.Unlock()
	return nil
}

func (s *Subscription) UpdateChannel(ch ChanID, update *ChanInfo) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.Update(update)
}

// PatchChannel applies an explicit partial update without clearing omitted fields.
func (s *Subscription) PatchChannel(ch ChanID, patch ChannelPatch) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.ApplyPatch(patch)
}

func (s *Subscription) Publish(ch ChanID, message *PublishMessage) error {
	return s.PublishMessage(ch, message)
}

func (s *Subscription) PublishMessage(ch ChanID, message *PublishMessage) error {
	channel, err := s.channel(ch)
	if err != nil {
		return err
	}
	return channel.Publish(message)
}

// ApplySubscriberUpdates validates all flags before applying any operation.
// Runtime failures may still leave earlier operations applied and are joined.
func (s *Subscription) ApplySubscriberUpdates(ch ChanID, updates []Update) error {
	for index, update := range updates {
		switch update.Flag {
		case SubscriberSubscribe, SubscriberUnsubscribe, SubscriberUpdate:
		default:
			return fmt.Errorf("subscriber update %d: %w: %d", index, ErrUnknownFlag, update.Flag)
		}
	}

	errs := make([]error, 0)
	for index, update := range updates {
		var err error
		switch update.Flag {
		case SubscriberSubscribe:
			err = s.Subscribe(ch, update.ID, update.Extra)
		case SubscriberUnsubscribe:
			err = s.UnSubscribe(ch, update.ID)
		case SubscriberUpdate:
			err = s.UpdateSubscriber(ch, update.ID, update.Extra)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("subscriber update %d for %q: %w", index, update.ID, err))
		}
	}
	return errors.Join(errs...)
}

func (s *Subscription) ApplyChannelUpdate(ch ChanID, update ChannelUpdate) error {
	switch update.Flag {
	case ChanCreate:
		info, ok := update.Extra.(*ChanInfo)
		if !ok {
			return ErrInvalidChannelInfo
		}
		return s.CreateChannel(ch, info)
	case ChanUpdate:
		info, ok := update.Extra.(*ChanInfo)
		if !ok {
			return ErrInvalidChannelInfo
		}
		return s.UpdateChannel(ch, info)
	case ChanDelete:
		return s.RemoveChannel(ch)
	default:
		return fmt.Errorf("%w: %d", ErrUnknownFlag, update.Flag)
	}
}

// Close removes all channels from the registry and drains them. It is idempotent
// and prevents subsequent channel creation.
func (s *Subscription) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	channels := make([]*MemoryChannel, 0, len(s.channels))
	for _, channel := range s.channels {
		channels = append(channels, channel)
	}
	s.channels = make(map[ChanID]*MemoryChannel)
	s.mu.Unlock()

	errs := make([]error, 0, len(channels))
	for _, channel := range channels {
		if err := channel.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
