package subscription

import (
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestPermission_Allows(t *testing.T) {
	p := PermRead | PermWrite
	assert.True(t, p.allows(MaskPermRead, MaskPermWrite))
}

func TestPermission_AllowsFalse(t *testing.T) {
	p := PermRead | PermWrite
	assert.False(t, p.allows(MaskPermAdmin))
	assert.False(t, p.allows(MaskPermWrite, MaskPermAdmin))
}

func TestPermission_Denies(t *testing.T) {
	p := PermRead | PermWrite
	assert.True(t, p.denies(MaskPermAdmin))
}

func TestPermission_DeniesFalse(t *testing.T) {
	p := PermRead | PermWrite
	assert.False(t, p.denies(MaskPermRead))
	assert.False(t, p.denies(MaskPermWrite))
}

func TestPermissionSystem(t *testing.T) {
	assert.True(t, PermSystem.allows(MaskPermSystem))
	assert.False(t, PermSystem.allows(MaskPermAdmin))
	assert.True(t, (PermRead|PermWrite).allows(MaskPermRead, MaskPermWrite))
}
