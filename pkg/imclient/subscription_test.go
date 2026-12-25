package imclient

import (
	"testing"

	"github.com/glide-im/glide/pkg/subscription"
	"github.com/stretchr/testify/assert"
)

func TestToRPCChannelInfo(t *testing.T) {
	parent := subscription.ChanID("parent")
	info := &subscription.ChanInfo{
		ID:      "channel",
		Type:    3,
		Muted:   true,
		Blocked: true,
		Closed:  true,
		Parent:  &parent,
		Child:   []subscription.ChanID{"child-a", "child-b"},
	}
	converted := toRPCChannelInfo(info)
	assert.Equal(t, "channel", converted.GetID())
	assert.Equal(t, int32(3), converted.GetType())
	assert.True(t, converted.GetMuted())
	assert.True(t, converted.GetBlocked())
	assert.True(t, converted.GetClosed())
	assert.Equal(t, "parent", converted.GetParent())
	assert.Equal(t, []string{"child-a", "child-b"}, converted.GetChildren())
	assert.Nil(t, toRPCChannelInfo(nil))
}
