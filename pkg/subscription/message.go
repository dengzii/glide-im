package subscription

const (
	NotifyTypeOffline = 2001
	NotifyTypeOnline  = 2002

	NotifyOnlineMembers = 2005
)

// NotifyMessage is the channel payload for membership and presence notifications.
type NotifyMessage struct {
	From string      `json:"from"`
	Type int         `json:"type"`
	Body interface{} `json:"body"`
}
