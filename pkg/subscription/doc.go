// Package subscription implements in-memory channels with permission checks,
// ordered chat persistence, and asynchronous fan-out to subscribers' online
// devices.
//
// Chat publication reserves queue capacity before assigning a sequence or
// writing to ChannelMessageStore. Queue-full and closed errors therefore do not
// persist the message. A successful return means the message was accepted for
// asynchronous fan-out; it is not a client delivery acknowledgement. Membership
// changes are committed synchronously, while their online/offline notifications
// are best-effort.
//
// Use NewSubscriptionWithOptions in new code. Subscription.Close and
// MemoryChannel.Close reject new work and drain publications accepted before
// closure. ChannelPatch distinguishes omitted metadata from explicit clearing;
// legacy ChanInfo updates preserve omitted Secret and hierarchy fields.
package subscription
