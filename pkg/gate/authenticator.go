package gate

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/glide-im/glide/pkg/hash"
	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/glide-im/glide/pkg/metrics"
)

// Credential validity policy. MaxAge bounds how old a credential may be;
// FutureSkew tolerates a small clock skew into the future but rejects credentials
// timestamped far ahead (which would otherwise never expire).
var (
	CredentialMaxAge     = 25 * time.Minute
	CredentialFutureSkew = 30 * time.Second
)

// replayCacheCap bounds the anti-replay cache size.
const replayCacheCap = 100000

type CredentialCrypto interface {
	EncryptCredentials(c *ClientAuthCredentials) ([]byte, error)

	DecryptCredentials(src []byte) (*ClientAuthCredentials, error)
}

// normalizeAesKey pads/truncates key to a valid AES key length (16/24/32).
func normalizeAesKey(key []byte) []byte {
	keyLen := len(key)
	var count int
	switch {
	case keyLen <= 16:
		count = 16 - keyLen
	case keyLen <= 24:
		count = 24 - keyLen
	case keyLen <= 32:
		count = 32 - keyLen
	default:
		return append([]byte(nil), key[:32]...)
	}
	if count == 0 {
		return append([]byte(nil), key...)
	}
	out := make([]byte, keyLen+count)
	copy(out, key)
	return out
}

// AesCBCCrypto cbc mode PKCS7 padding.
//
// NOTE: CBC provides confidentiality but NOT integrity. It is kept as the legacy
// wire format (version < 2) for compatibility with existing credential producers.
// New producers should use AesGCMCrypto (version 2). The padding removal below is
// fully validated and constant-time to avoid padding-oracle leaks.
type AesCBCCrypto struct {
	Key []byte
}

func NewAesCBCCrypto(key []byte) *AesCBCCrypto {
	return &AesCBCCrypto{Key: normalizeAesKey(key)}
}

func (a *AesCBCCrypto) EncryptCredentials(c *ClientAuthCredentials) ([]byte, error) {
	jsonBytes, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}

	// generate random iv
	iv := make([]byte, aes.BlockSize)
	if _, err = rand.Read(iv); err != nil {
		return nil, err
	}

	encryptBody, err := a.Encrypt(jsonBytes, iv)
	if err != nil {
		return nil, err
	}

	// NOTE: append iv
	encrypt := make([]byte, 0, len(iv)+len(encryptBody))
	encrypt = append(encrypt, iv...)
	encrypt = append(encrypt, encryptBody...)

	// base64 encoding encrypted json credentials
	b64Bytes := make([]byte, base64.RawStdEncoding.EncodedLen(len(encrypt)))
	base64.RawStdEncoding.Encode(b64Bytes, encrypt)
	return b64Bytes, nil
}

func (a *AesCBCCrypto) DecryptCredentials(src []byte) (*ClientAuthCredentials, error) {
	encrypt := make([]byte, base64.RawStdEncoding.DecodedLen(len(src)))
	n, err := base64.RawStdEncoding.Decode(encrypt, src)
	if err != nil {
		return nil, err
	}
	encrypt = encrypt[:n]
	// Need at least a full IV plus one ciphertext block.
	if len(encrypt) < aes.BlockSize+aes.BlockSize {
		return nil, errors.New("credential too short")
	}
	iv := encrypt[:aes.BlockSize]
	encryptBody := encrypt[aes.BlockSize:]
	if len(encryptBody)%aes.BlockSize != 0 {
		return nil, errors.New("invalid credential length")
	}

	jsonBytes, err := a.Decrypt(encryptBody, iv)
	if err != nil {
		return nil, err
	}

	credentials := ClientAuthCredentials{}
	if err = json.Unmarshal(jsonBytes, &credentials); err != nil {
		return nil, err
	}
	return &credentials, nil
}

func (a *AesCBCCrypto) Encrypt(src, iv []byte) ([]byte, error) {
	block, err := aes.NewCipher(a.Key)
	if err != nil {
		return nil, err
	}
	// padding (PKCS7) on a copy so the caller's slice is never mutated.
	blockSize := block.BlockSize()
	padding := blockSize - len(src)%blockSize
	padded := make([]byte, len(src)+padding)
	copy(padded, src)
	for i := len(src); i < len(padded); i++ {
		padded[i] = byte(padding)
	}

	if len(iv) != blockSize {
		iv = a.cbcIVPending(iv, blockSize)
	}

	encryptData := make([]byte, len(padded))
	mode := cipher.NewCBCEncrypter(block, iv)
	mode.CryptBlocks(encryptData, padded)
	return encryptData, nil
}

func (a *AesCBCCrypto) Decrypt(src, iv []byte) ([]byte, error) {
	block, err := aes.NewCipher(a.Key)
	if err != nil {
		return nil, err
	}
	blockSize := block.BlockSize()
	if len(src) == 0 || len(src)%blockSize != 0 {
		return nil, errors.New("invalid ciphertext length")
	}
	if len(iv) != blockSize {
		iv = a.cbcIVPending(iv, blockSize)
	}

	dst := make([]byte, len(src))
	mode := cipher.NewCBCDecrypter(block, iv)
	mode.CryptBlocks(dst, src)

	// Fully validate PKCS7 padding in constant time.
	unpadding, ok := pkcs7Unpad(dst, blockSize)
	if !ok {
		return nil, errors.New("invalid padding")
	}
	return dst[:unpadding], nil
}

// pkcs7Unpad validates and strips PKCS7 padding, returning the content length.
// It checks the pad length range and every padding byte, using constant-time
// comparisons to avoid leaking padding validity via timing.
func pkcs7Unpad(dst []byte, blockSize int) (int, bool) {
	length := len(dst)
	if length == 0 || length%blockSize != 0 {
		return 0, false
	}
	padLen := int(dst[length-1])
	if padLen == 0 || padLen > blockSize || padLen > length {
		return 0, false
	}
	var good byte = 1
	for i := length - padLen; i < length; i++ {
		good &= byte(subtle.ConstantTimeByteEq(dst[i], byte(padLen)))
	}
	if good != 1 {
		return 0, false
	}
	return length - padLen, true
}

func (a *AesCBCCrypto) cbcIVPending(iv []byte, blockSize int) []byte {
	k := len(iv)
	if k < blockSize {
		return append(iv, bytes.Repeat([]byte{0}, blockSize-k)...)
	} else if k > blockSize {
		return iv[0:blockSize]
	}
	return iv
}

// AesGCMCrypto provides authenticated encryption (AEAD) for credentials. This is
// the recommended format (version 2): it guarantees both confidentiality and
// integrity, so tampered credentials are rejected.
type AesGCMCrypto struct {
	Key []byte
}

func NewAesGCMCrypto(key []byte) *AesGCMCrypto {
	// Derive a fixed 32-byte key (AES-256) from the provided key material.
	k := sha256.Sum256(key)
	return &AesGCMCrypto{Key: k[:]}
}

func (a *AesGCMCrypto) gcm() (cipher.AEAD, error) {
	block, err := aes.NewCipher(a.Key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func (a *AesGCMCrypto) EncryptCredentials(c *ClientAuthCredentials) ([]byte, error) {
	jsonBytes, err := json.Marshal(c)
	if err != nil {
		return nil, err
	}
	g, err := a.gcm()
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, g.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return nil, err
	}
	// Seal prepends the nonce to the ciphertext+tag.
	sealed := g.Seal(nonce, nonce, jsonBytes, nil)
	out := make([]byte, base64.RawStdEncoding.EncodedLen(len(sealed)))
	base64.RawStdEncoding.Encode(out, sealed)
	return out, nil
}

func (a *AesGCMCrypto) DecryptCredentials(src []byte) (*ClientAuthCredentials, error) {
	sealed := make([]byte, base64.RawStdEncoding.DecodedLen(len(src)))
	n, err := base64.RawStdEncoding.Decode(sealed, src)
	if err != nil {
		return nil, err
	}
	sealed = sealed[:n]
	g, err := a.gcm()
	if err != nil {
		return nil, err
	}
	if len(sealed) < g.NonceSize() {
		return nil, errors.New("credential too short")
	}
	nonce, ciphertext := sealed[:g.NonceSize()], sealed[g.NonceSize():]
	jsonBytes, err := g.Open(nil, nonce, ciphertext, nil)
	if err != nil {
		return nil, err
	}
	credentials := ClientAuthCredentials{}
	if err = json.Unmarshal(jsonBytes, &credentials); err != nil {
		return nil, err
	}
	return &credentials, nil
}

// Authenticator handle client authentication message
type Authenticator struct {
	// credentialCrypto is the legacy CBC format (version < 2).
	credentialCrypto CredentialCrypto
	// gcmCrypto is the authenticated format (version >= 2).
	gcmCrypto CredentialCrypto
	gateway   DefaultGateway

	// clock drives credential expiry and replay-window checks (injectable).
	clock Clock
	// tempID generates the throwaway ID used when kicking an existing session.
	tempID func(gateID string) (ID, error)

	replayMu sync.Mutex
	replay   map[string]int64
}

func NewAuthenticator(gateway DefaultGateway, key string) *Authenticator {
	k := sha512.Sum512([]byte(key))
	return &Authenticator{
		credentialCrypto: NewAesCBCCrypto(k[:]),
		gcmCrypto:        NewAesGCMCrypto(k[:]),
		gateway:          gateway,
		clock:            realClock{},
		tempID:           GenTempID,
		replay:           map[string]int64{},
	}
}

// cryptoFor selects the credential format by version. Version >= 2 uses GCM;
// older versions use the legacy CBC format for backward compatibility.
func (a *Authenticator) cryptoFor(version int) CredentialCrypto {
	if version >= 2 {
		return a.gcmCrypto
	}
	return a.credentialCrypto
}

func (a *Authenticator) MessageInterceptor(dc DefaultClient, msg *messages.GlideMessage) bool {
	// Only message-delivery actions require a ticket.
	switch msg.Action {
	case messages.ActionGroupMessage, messages.ActionChatMessage, messages.ActionChatMessageResend:
	default:
		return false
	}

	cred := dc.GetCredentials()
	id := dc.GetInfo().ID

	// Unauthenticated clients must NOT bypass the ticket check.
	if cred == nil || cred.Secrets == nil {
		_ = a.gateway.EnqueueMessage(id, messages.NewMessage(msg.GetSeq(), messages.ActionNotifyForbidden, "no credentials"))
		return true
	}

	secret := cred.Secrets.MessageDeliverSecret
	if secret == "" {
		_ = a.gateway.EnqueueMessage(id, messages.NewMessage(msg.GetSeq(), messages.ActionNotifyForbidden, "no message deliver secret"))
		return true
	}

	ticket := msg.Ticket
	if len(ticket) != 40 {
		_ = a.gateway.EnqueueMessage(id, messages.NewMessage(msg.GetSeq(), messages.ActionNotifyForbidden, "invalid ticket"))
		return true
	}
	var expectTicket string
	if uc, ok := dc.(*UserClient); ok {
		expectTicket = uc.expectedTicket(msg.To, secret, id.UID())
	} else {
		sum1 := hash.SHA1(secret + msg.To)
		expectTicket = hash.SHA1(secret + id.UID() + sum1)
	}

	if !constantTimeEqualHex(ticket, expectTicket) {
		// Never log the secret or the expected ticket.
		logger.I("invalid ticket, client=%s, to=%s", id.UID(), msg.To)
		_ = a.gateway.EnqueueMessage(id, messages.NewMessage(msg.GetSeq(), messages.ActionNotifyForbidden, "ticket expired"))
		return true
	}
	return false
}

// expectedTicket returns the delivery ticket for (to, secret), recomputing the
// two SHA1 hashes only when the peer or the secret changes. For a steady chat
// pair this removes all per-message hashing allocations.
func (c *UserClient) expectedTicket(to, secret, uid string) string {
	c.ticketMu.Lock()
	if c.ticketVal != "" && c.ticketTo == to && c.ticketSecret == secret {
		v := c.ticketVal
		c.ticketMu.Unlock()
		return v
	}
	c.ticketMu.Unlock()
	sum1 := hash.SHA1(secret + to)
	v := hash.SHA1(secret + uid + sum1)
	c.ticketMu.Lock()
	c.ticketTo, c.ticketSecret, c.ticketVal = to, secret, v
	c.ticketMu.Unlock()
	return v
}

// constantTimeEqualHex compares two hex strings case-insensitively in constant
// time (for equal lengths).
func constantTimeEqualHex(a, b string) bool {
	ab := []byte(strings.ToLower(a))
	bb := []byte(strings.ToLower(b))
	if len(ab) != len(bb) {
		return false
	}
	return subtle.ConstantTimeCompare(ab, bb) == 1
}

func (a *Authenticator) ClientAuthMessageInterceptor(dc DefaultClient, msg *messages.GlideMessage) (intercept bool) {
	if msg.Action != messages.ActionAuthenticate {
		return false
	}
	intercept = true
	started := time.Now()
	wasTemporary := dc.GetInfo().ID.IsTemp()

	errMsg := a.authenticate(dc, msg)
	result := "success"
	switch errMsg {
	case "":
		if wasTemporary {
			metrics.ConnectionAuthenticated()
		}
	case "invalid authenticate message":
		result = "invalid_message"
	case "credential expired":
		result = "expired"
	case "credential replay":
		result = "replay"
	default:
		result = "failed"
	}
	metrics.ObserveAuthentication(result, time.Since(started))
	if errMsg != "" {
		_ = a.gateway.EnqueueMessage(dc.GetInfo().ID, messages.NewMessage(msg.GetSeq(), messages.ActionNotifyError, errMsg))
	} else {
		_ = a.gateway.EnqueueMessage(dc.GetInfo().ID, messages.NewMessage(msg.GetSeq(), messages.ActionNotifySuccess, nil))
	}
	return
}

// authenticate performs the credential authentication, returning a non-empty
// error message on failure.
func (a *Authenticator) authenticate(dc DefaultClient, msg *messages.GlideMessage) string {
	credential := EncryptedCredential{}
	if err := msg.Data.Deserialize(&credential); err != nil {
		return "invalid authenticate message"
	}
	if len(credential.Credential) < 5 {
		return "invalid authenticate message"
	}

	authCredentials, err := a.cryptoFor(credential.Version).DecryptCredentials([]byte(credential.Credential))
	if err != nil {
		return "invalid authenticate message"
	}
	if err = authCredentials.validate(); err != nil {
		return "invalid authenticate message"
	}

	span := a.clock.Now().UnixMilli() - authCredentials.Timestamp
	if span > CredentialMaxAge.Milliseconds() {
		return "credential expired"
	}
	if span < -CredentialFutureSkew.Milliseconds() {
		return "credential expired"
	}

	if a.isReplay(credential.Credential, dc, authCredentials) {
		return "credential replay"
	}

	if _, err = a.updateClient(dc, authCredentials); err != nil {
		logger.E("authenticate update client failed: %v", err)
		return "authenticate failed"
	}
	a.markUsed(credential.Credential)
	return ""
}

func credentialDigest(credential string) string {
	sum := sha256.Sum256([]byte(credential))
	return hex.EncodeToString(sum[:])
}

// isReplay reports whether this credential blob was already used within its
// validity window. Idempotent re-authentication on an already-authenticated
// connection for the same user is allowed.
func (a *Authenticator) isReplay(credential string, dc DefaultClient, cred *ClientAuthCredentials) bool {
	digest := credentialDigest(credential)
	now := a.clock.Now().UnixMilli()

	a.replayMu.Lock()
	defer a.replayMu.Unlock()
	exp, ok := a.replay[digest]
	if !ok || now >= exp {
		return false
	}
	info := dc.GetInfo()
	if !info.ID.IsTemp() && info.ID.UID() == cred.UserID {
		return false
	}
	return true
}

func (a *Authenticator) markUsed(credential string) {
	digest := credentialDigest(credential)
	now := a.clock.Now().UnixMilli()
	exp := now + CredentialMaxAge.Milliseconds()

	a.replayMu.Lock()
	defer a.replayMu.Unlock()
	if len(a.replay) >= replayCacheCap {
		for k, e := range a.replay {
			if now >= e {
				delete(a.replay, k)
			}
		}
	}
	a.replay[digest] = exp
}

func (a *Authenticator) updateClient(dc DefaultClient, authCredentials *ClientAuthCredentials) (ID, error) {
	oldID := dc.GetInfo().ID
	newID := NewID2(authCredentials.UserID)

	err := a.gateway.SetClientID(oldID, newID)
	if IsIDAlreadyExist(err) {
		if newID.Equals(oldID) {
			// already authenticated as this user
			dc.SetCredentials(authCredentials)
			return newID, nil
		}
		// Kick the existing session: move it to a temp ID, notify it, then exit it
		// (graceful exit delivers the kick-out message before closing).
		tempID, terr := a.tempID("")
		if terr != nil {
			return "", terr
		}
		if err = a.gateway.SetClientID(newID, tempID); err != nil {
			return "", err
		}
		kickOut := messages.NewMessage(0, messages.ActionNotifyKickOut, &messages.KickOutNotify{
			DeviceName: authCredentials.DeviceName,
			DeviceId:   authCredentials.DeviceID,
		})
		_ = a.gateway.EnqueueMessage(tempID, kickOut)
		metrics.Kickout()
		_ = a.gateway.ExitClient(tempID)
		if err = a.gateway.SetClientID(oldID, newID); err != nil {
			return "", err
		}
	} else if err != nil {
		return "", err
	}

	// Publish credentials only after the ID change succeeded, so a failed auth
	// never leaves the client holding credentials with an unchanged ID.
	dc.SetCredentials(authCredentials)
	return newID, nil
}
