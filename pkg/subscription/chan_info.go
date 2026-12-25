package subscription

type ChanType int32

const (
	ChanTypeUnknown ChanType = 0
)

// ChanInfo contains channel state and optional hierarchy metadata. Secret, when
// non-empty, is used to validate subscriber tickets.
type ChanInfo struct {
	ID   ChanID   `json:"id"`
	Type ChanType `json:"type"`

	Muted   bool `json:"muted"`
	Blocked bool `json:"blocked"`
	Closed  bool `json:"closed"`

	Secret string `json:"secret,omitempty"`

	Parent *ChanID  `json:"parent,omitempty"`
	Child  []ChanID `json:"children,omitempty"`
}

func NewChanInfo(id ChanID, channelType ChanType) *ChanInfo {
	return &ChanInfo{ID: id, Type: channelType}
}

// ChannelPatch distinguishes omitted fields from explicit zero values. Pointer
// fields are updated only when non-nil. Set UpdateChild to replace Child;
// ClearParent takes precedence over Parent. A closed channel cannot be reopened.
type ChannelPatch struct {
	Type    *ChanType
	Muted   *bool
	Blocked *bool
	Closed  *bool
	Secret  *string

	Parent      *ChanID
	ClearParent bool
	Child       []ChanID
	UpdateChild bool
}
