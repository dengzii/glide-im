package subscription

// Channel is the contract implemented by an in-memory subscription channel.
// Implementations validate membership and permissions before accepting messages.
type Channel interface {
	// Subscribe adds a subscriber or updates its options when it already exists.
	Subscribe(id SubscriberID, extra interface{}) error

	// UpdateSubscriber updates an existing subscriber without creating one.
	UpdateSubscriber(id SubscriberID, extra interface{}) error

	// Unsubscribe removes a subscriber.
	Unsubscribe(id SubscriberID) error

	// Update applies the legacy, non-nil-preserving update semantics. Use
	// ApplyPatch when an empty value must explicitly clear existing metadata.
	Update(i *ChanInfo) error

	// ApplyPatch updates only fields explicitly present in the patch.
	ApplyPatch(patch ChannelPatch) error

	// Publish validates and queues a message for delivery.
	Publish(msg *PublishMessage) error

	// GetSubscribers returns a snapshot of subscriber IDs.
	GetSubscribers() []string

	// Close stops accepting work and drains accepted messages.
	Close() error
}
