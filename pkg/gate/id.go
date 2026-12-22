package gate

import (
	"crypto/rand"
	"encoding/hex"
	"io"
)

// GenTempID generates a temporary ID.
// The random part is a UUID v4 generated from a cryptographically secure
// random source, so IDs are unpredictable and do not collide even when many
// connections are created within the same clock tick.
func GenTempID(gateID string) (ID, error) {
	uuid, err := newUUID()
	if err != nil {
		return "", err
	}
	return NewID(gateID, tempIdPrefix+uuid, ""), nil
}

func newUUID() (string, error) {
	var uuid [16]byte
	if _, err := io.ReadFull(rand.Reader, uuid[:]); err != nil {
		return "", err
	}
	uuid[6] = (uuid[6] & 0x0f) | 0x40
	uuid[8] = (uuid[8] & 0x3f) | 0x80

	var buf [36]byte
	hex.Encode(buf[0:8], uuid[:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], uuid[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], uuid[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], uuid[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:], uuid[10:])
	return string(buf[:]), nil
}
