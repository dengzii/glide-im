package subscription

// Permission is a bit set of subscriber permissions. Numeric values are kept
// compatible with the original wire representation.
type Permission int64

const (
	PermNone   Permission = 0
	PermRead   Permission = 1 << 1
	PermWrite  Permission = 1 << 2
	PermAdmin  Permission = 1 << 4
	PermSystem Permission = 1 << 8
)

// PermMask identifies an actual permission bit mask.
type PermMask int64

const (
	MaskPermRead   = PermMask(PermRead)
	MaskPermWrite  = PermMask(PermWrite)
	MaskPermAdmin  = PermMask(PermAdmin)
	MaskPermSystem = PermMask(PermSystem)
)

// allows reports whether perm contains every requested permission mask.
func (perm Permission) allows(masks ...PermMask) bool {
	for _, mask := range masks {
		if perm.denies(mask) {
			return false
		}
	}
	return true
}

func (perm Permission) denies(mask PermMask) bool {
	return perm&Permission(mask) != Permission(mask)
}
