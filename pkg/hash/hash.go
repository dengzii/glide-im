package hash

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"math/bits"
)

const (
	c1_32 uint32 = 0xcc9e2d51
	c2_32 uint32 = 0x1b873593
)

// SHA1 returns the lowercase hexadecimal SHA-1 digest of str. It is used for
// protocol-compatible ticket derivation, not for password storage.
func SHA1(str string) string {
	h := sha1.New()
	_, _ = h.Write([]byte(str))
	return hex.EncodeToString(h.Sum(nil))
}

// Hash computes the 32-bit MurmurHash3 digest of data using seed.
func Hash(data []byte, seed uint32) uint32 {

	h1 := seed

	nblocks := len(data) / 4
	for i := 0; i < nblocks; i++ {
		// Bounds-checked little-endian block read; compiles to a single load
		// on amd64/arm64. The previous unsafe uintptr arithmetic tripped
		// -race checkptr when the end pointer landed one past the allocation.
		k1 := binary.LittleEndian.Uint32(data[i*4:])

		k1 *= c1_32
		k1 = bits.RotateLeft32(k1, 15)
		k1 *= c2_32

		h1 ^= k1
		h1 = bits.RotateLeft32(h1, 13)
		h1 = h1*4 + h1 + 0xe6546b64
	}

	tail := data[nblocks*4:]

	var k1 uint32
	switch len(tail) & 3 {
	case 3:
		k1 ^= uint32(tail[2]) << 16
		fallthrough
	case 2:
		k1 ^= uint32(tail[1]) << 8
		fallthrough
	case 1:
		k1 ^= uint32(tail[0])
		k1 *= c1_32
		k1 = bits.RotateLeft32(k1, 15)
		k1 *= c2_32
		h1 ^= k1
	}

	h1 ^= uint32(len(data))

	h1 ^= h1 >> 16
	h1 *= 0x85ebca6b
	h1 ^= h1 >> 13
	h1 *= 0xc2b2ae35
	h1 ^= h1 >> 16

	return h1
}
