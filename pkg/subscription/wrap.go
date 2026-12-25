package subscription

// NewSubscribeWrap returns the imperative API directly. It remains for source
// compatibility with callers that previously adapted the flag-based service.
func NewSubscribeWrap(subscribe SubscribeWrap) SubscribeWrap {
	return subscribe
}
