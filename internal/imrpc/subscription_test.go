package imrpc

import (
	"testing"

	"github.com/glide-im/glide/api/imv1"
	"github.com/glide-im/glide/pkg/subscription"
	"github.com/stretchr/testify/assert"
)

func TestFromRPCChannelInfo(t *testing.T) {
	converted := fromRPCChannelInfo("channel", &imv1.ChannelInfo{
		ID:       "ignored-in-favor-of-request-id",
		Type:     3,
		Muted:    true,
		Blocked:  true,
		Closed:   true,
		Parent:   "parent",
		Children: []string{"child-a", "child-b"},
	})
	assert.Equal(t, subscription.ChanID("channel"), converted.ID)
	assert.Equal(t, subscription.ChanType(3), converted.Type)
	assert.True(t, converted.Muted)
	assert.True(t, converted.Blocked)
	assert.True(t, converted.Closed)
	assert.Equal(t, subscription.ChanID("parent"), *converted.Parent)
	assert.Equal(t, []subscription.ChanID{"child-a", "child-b"}, converted.Child)
	assert.Nil(t, fromRPCChannelInfo("channel", nil))
}
