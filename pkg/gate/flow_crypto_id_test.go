package gate

import (
	"crypto/sha512"
	"encoding/base64"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func testKey() []byte {
	k := sha512.Sum512([]byte("test-secret"))
	return k[:]
}

func TestCrypto_CBC_RoundTrip(t *testing.T) {
	cbc := NewAesCBCCrypto(testKey())
	cred := &ClientAuthCredentials{UserID: "u1", DeviceID: "d1", Timestamp: time.Now().UnixMilli(),
		Secrets: &ClientSecrets{MessageDeliverSecret: "s"}}
	enc, err := cbc.EncryptCredentials(cred)
	assert.NoError(t, err)
	dec, err := cbc.DecryptCredentials(enc)
	assert.NoError(t, err)
	assert.Equal(t, "u1", dec.UserID)
	assert.Equal(t, "d1", dec.DeviceID)
	assert.Equal(t, "s", dec.Secrets.MessageDeliverSecret)
}

func TestCrypto_CBC_ShortInput(t *testing.T) {
	cbc := NewAesCBCCrypto(testKey())
	assert.NotPanics(t, func() {
		_, err := cbc.DecryptCredentials([]byte("AAAAAAAAAAAA")) // 9 decoded bytes < IV+block
		assert.Error(t, err)
	})
}

func TestCrypto_CBC_BadPadding(t *testing.T) {
	cbc := NewAesCBCCrypto(testKey())
	enc, err := cbc.EncryptCredentials(&ClientAuthCredentials{UserID: "u", Timestamp: time.Now().UnixMilli()})
	assert.NoError(t, err)
	raw, err := base64.RawStdEncoding.DecodeString(string(enc))
	assert.NoError(t, err)
	raw[len(raw)-1] ^= 0xFF // corrupt padding block
	out := []byte(base64.RawStdEncoding.EncodeToString(raw))
	_, err = cbc.DecryptCredentials(out)
	assert.Error(t, err, "invalid padding must be rejected")
}

func TestCrypto_CBC_TamperBody(t *testing.T) {
	cbc := NewAesCBCCrypto(testKey())
	enc, err := cbc.EncryptCredentials(&ClientAuthCredentials{UserID: "u", Timestamp: time.Now().UnixMilli()})
	assert.NoError(t, err)
	raw, _ := base64.RawStdEncoding.DecodeString(string(enc))
	raw[20] ^= 0xFF // corrupt a ciphertext body block
	out := []byte(base64.RawStdEncoding.EncodeToString(raw))
	_, err = cbc.DecryptCredentials(out)
	assert.Error(t, err)
}

func TestCrypto_GCM_RoundTrip(t *testing.T) {
	g := NewAesGCMCrypto(testKey())
	cred := &ClientAuthCredentials{UserID: "u1", Timestamp: time.Now().UnixMilli()}
	enc, err := g.EncryptCredentials(cred)
	assert.NoError(t, err)
	dec, err := g.DecryptCredentials(enc)
	assert.NoError(t, err)
	assert.Equal(t, "u1", dec.UserID)
}

func TestCrypto_GCM_Tamper(t *testing.T) {
	g := NewAesGCMCrypto(testKey())
	enc, err := g.EncryptCredentials(&ClientAuthCredentials{UserID: "u", Timestamp: time.Now().UnixMilli()})
	assert.NoError(t, err)
	raw, _ := base64.RawStdEncoding.DecodeString(string(enc))
	raw[len(raw)-1] ^= 0xFF
	out := []byte(base64.RawStdEncoding.EncodeToString(raw))
	_, err = g.DecryptCredentials(out)
	assert.Error(t, err, "AEAD must reject tampered credentials")
}

func TestCrypto_GCM_ShortInput(t *testing.T) {
	g := NewAesGCMCrypto(testKey())
	assert.NotPanics(t, func() {
		_, err := g.DecryptCredentials([]byte("AAAA"))
		assert.Error(t, err)
	})
}

func TestCrypto_KeyNormalization(t *testing.T) {
	cases := map[int]int{8: 16, 16: 16, 20: 24, 24: 24, 32: 32, 64: 32}
	for in, want := range cases {
		key := make([]byte, in)
		got := NewAesCBCCrypto(key).Key
		assert.Len(t, got, want, "input key length %d", in)
	}
}

func TestCrypto_EncryptDoesNotMutateInput(t *testing.T) {
	cbc := NewAesCBCCrypto(testKey())
	src := []byte("0123456789abcdef0123456789abcdef") // 32 bytes, multiple of block
	backup := append([]byte(nil), src...)
	_, err := cbc.Encrypt(src, make([]byte, 16))
	assert.NoError(t, err)
	assert.Equal(t, backup, src, "Encrypt must not mutate the caller's slice")
}

func TestCrypto_VersionDispatch(t *testing.T) {
	a := NewAuthenticator(newTestImpl(newFakeClock()), "k")
	assert.Equal(t, a.credentialCrypto, a.cryptoFor(0))
	assert.Equal(t, a.credentialCrypto, a.cryptoFor(1))
	assert.Equal(t, a.gcmCrypto, a.cryptoFor(2))
	assert.Equal(t, a.gcmCrypto, a.cryptoFor(3))
}

func TestID_ParseParts(t *testing.T) {
	id := NewID("gate", "uid", "dev")
	assert.Equal(t, "gate", id.Gateway())
	assert.Equal(t, "uid", id.UID())
	assert.Equal(t, "dev", id.Device())

	id2 := NewID2("uid")
	assert.Equal(t, "", id2.Gateway())
	assert.Equal(t, "uid", id2.UID())
	assert.Equal(t, "", id2.Device())
}

func TestID_SetGateway_ReplacesSharedPrefix(t *testing.T) {
	id := NewID("gate2", "uid", "dev")
	assert.True(t, id.SetGateway("gate"))
	assert.Equal(t, "gate_uid_dev", string(id))
	// No-op when already equal.
	assert.False(t, id.SetGateway("gate"))
}

func TestID_SetGateway_Clear(t *testing.T) {
	id := NewID("g", "uid", "dev")
	assert.True(t, id.SetGateway(""))
	assert.Equal(t, "_uid_dev", string(id))
}

func TestID_SetDevice_Clear(t *testing.T) {
	id := NewID("", "uid", "web")
	assert.True(t, id.SetDevice(""))
	assert.Equal(t, "_uid_", string(id))
}

func TestID_Equals_NoCollision(t *testing.T) {
	a := NewID("", "ab", "c")
	b := NewID("", "a", "bc")
	assert.False(t, a.Equals(b), "concatenation must not cause false equality")
	assert.True(t, a.Equals(NewID("", "ab", "c")))
	assert.False(t, a.Equals(NewID("", "ab", "d")))
}

func TestID_Malformed(t *testing.T) {
	id := ID("foo")
	assert.Equal(t, "", id.UID())        // part 1 missing
	assert.Equal(t, "foo", id.Gateway()) // part 0 is the whole string
	assert.False(t, id.IsTemp())
	assert.False(t, id.SetGateway("g")) // not 3 parts => no change
	assert.Equal(t, ID("foo"), id)
}

func TestID_TempUnique(t *testing.T) {
	seen := map[ID]struct{}{}
	for i := 0; i < 20000; i++ {
		id, err := GenTempID("g")
		assert.NoError(t, err)
		assert.True(t, id.IsTemp())
		_, dup := seen[id]
		assert.False(t, dup, "duplicate temp ID: %s", id)
		seen[id] = struct{}{}
	}
}
