package gate

import (
	"testing"
	"time"

	"github.com/glide-im/glide/pkg/hash"
	"github.com/glide-im/glide/pkg/messages"
	"github.com/stretchr/testify/assert"
)

// authClient attaches and runs a temporary client for auth tests.
func authClient(t *testing.T, impl *Impl, clock Clock) (DefaultClient, *testConn) {
	tc := newTestConn()
	cli := attachClient(impl, tc, clock, mustTempID(t, "g"), quietConfig(false), nil)
	cli.Run()
	return cli, tc
}

// credAt builds a credential timestamped at the (fake) clock's current time.
func credAt(clock Clock, uid, secret string) *ClientAuthCredentials {
	return &ClientAuthCredentials{
		UserID:    uid,
		Timestamp: clock.Now().UnixMilli(),
		Secrets:   &ClientSecrets{MessageDeliverSecret: secret},
	}
}

func TestFlowAuth_Success(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, tc := authClient(t, impl, clock)

	msg := authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s"))
	assert.True(t, impl.authenticator.ClientAuthMessageInterceptor(cli, msg))

	info := cli.GetInfo()
	assert.Equal(t, "u1", info.ID.UID())
	assert.NotNil(t, cli.GetCredentials())
	assert.True(t, waitFor(func() bool { return hasAction(tc.writtenActions(), string(messages.ActionNotifySuccess)) }, 2*time.Second))
}

// End-to-end: an authenticate message arriving on the connection is intercepted
// and authenticates the client.
func TestFlowAuth_UpstreamAuthenticate(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, tc := authClient(t, impl, clock)

	tc.feedMessage(authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s")))
	assert.True(t, waitFor(func() bool { return cli.GetInfo().ID.UID() == "u1" }, 2*time.Second))
	assert.True(t, waitFor(func() bool { return hasAction(tc.writtenActions(), string(messages.ActionNotifySuccess)) }, 2*time.Second))
}

func TestFlowAuth_InvalidCredential(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, tc := authClient(t, impl, clock)

	msg := messages.NewMessage(1, messages.ActionAuthenticate, &EncryptedCredential{Version: 0, Credential: "AAAAAAAAAAAA"})
	impl.authenticator.ClientAuthMessageInterceptor(cli, msg)

	assert.True(t, cli.GetInfo().ID.IsTemp(), "invalid credential must not authenticate")
	assert.Nil(t, cli.GetCredentials(), "credentials must not be published on failure")
	assert.True(t, waitFor(func() bool { return hasAction(tc.writtenActions(), string(messages.ActionNotifyError)) }, 2*time.Second))
}

func TestFlowAuth_EmptyUserID(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)

	msg := authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "", "s"))
	impl.authenticator.ClientAuthMessageInterceptor(cli, msg)
	assert.True(t, cli.GetInfo().ID.IsTemp())
	assert.Nil(t, cli.GetCredentials())
}

func TestFlowAuth_Expired(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)

	cred := credAt(clock, "u1", "s")
	cred.Timestamp = clock.Now().Add(-30 * time.Minute).UnixMilli()
	impl.authenticator.ClientAuthMessageInterceptor(cli, authMessage(t, impl.authenticator.credentialCrypto, 0, cred))
	assert.True(t, cli.GetInfo().ID.IsTemp())
}

func TestFlowAuth_FutureTimestamp(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)

	cred := credAt(clock, "u1", "s")
	cred.Timestamp = clock.Now().Add(10 * time.Minute).UnixMilli()
	impl.authenticator.ClientAuthMessageInterceptor(cli, authMessage(t, impl.authenticator.credentialCrypto, 0, cred))
	assert.True(t, cli.GetInfo().ID.IsTemp(), "future-dated credential must be rejected")
}

func TestFlowAuth_ReplayOnNewConnection(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli1, _ := authClient(t, impl, clock)
	msg := authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s"))
	impl.authenticator.ClientAuthMessageInterceptor(cli1, msg)
	assert.Equal(t, "u1", cli1.GetInfo().ID.UID())

	// Same credential blob on a different (temp) connection => replay.
	cli2, tc2 := authClient(t, impl, clock)
	impl.authenticator.ClientAuthMessageInterceptor(cli2, msg)
	assert.True(t, cli2.GetInfo().ID.IsTemp(), "replayed credential must be rejected on a new connection")
	assert.True(t, waitFor(func() bool { return hasAction(tc2.writtenActions(), string(messages.ActionNotifyError)) }, 2*time.Second))
}

func TestFlowAuth_IdempotentReauth(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)
	msg := authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s"))
	impl.authenticator.ClientAuthMessageInterceptor(cli, msg)
	// Re-auth on the already-authenticated connection is allowed.
	impl.authenticator.ClientAuthMessageInterceptor(cli, msg)
	assert.Equal(t, "u1", cli.GetInfo().ID.UID())
}

func TestFlowAuth_KickOutExistingSession(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	// Deterministic kick ID.
	impl.authenticator.tempID = func(string) (ID, error) { return NewID("g", "kicked", ""), nil }

	cliA, tcA := authClient(t, impl, clock)
	impl.authenticator.ClientAuthMessageInterceptor(cliA, authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s")))
	assert.Equal(t, "u1", cliA.GetInfo().ID.UID())

	// A second connection authenticates as the same user => kicks A.
	cliB, _ := authClient(t, impl, clock)
	impl.authenticator.ClientAuthMessageInterceptor(cliB, authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "u1", "s")))

	assert.Equal(t, "u1", cliB.GetInfo().ID.UID(), "new connection takes over the user ID")
	assert.True(t, waitFor(func() bool { return !cliA.IsRunning() }, 2*time.Second), "kicked session must be exited")
	assert.True(t, waitFor(func() bool { return hasAction(tcA.writtenActions(), string(messages.ActionNotifyKickOut)) }, 2*time.Second), "kicked session must be notified")
	assert.Nil(t, impl.GetClient(NewID("g", "kicked", "")), "kicked temp session must be removed")
	assert.Equal(t, cliB, impl.GetClient(NewID("g", "u1", "")))
}

func TestFlowAuth_GCMVersion(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)

	msg := authMessage(t, impl.authenticator.gcmCrypto, 2, credAt(clock, "u2", "s"))
	impl.authenticator.ClientAuthMessageInterceptor(cli, msg)
	assert.Equal(t, "u2", cli.GetInfo().ID.UID())
}

func TestFlowAuth_TicketUnauthenticatedIntercepted(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)
	chat := messages.NewMessage(1, messages.ActionChatMessage, nil)
	assert.True(t, impl.authenticator.MessageInterceptor(cli, chat), "chat without credentials must be intercepted")
}

func TestFlowAuth_TicketValidation(t *testing.T) {
	clock := newFakeClock()
	impl := newTestImpl(clock)
	cli, _ := authClient(t, impl, clock)
	impl.authenticator.ClientAuthMessageInterceptor(cli, authMessage(t, impl.authenticator.credentialCrypto, 0, credAt(clock, "from", "secret")))

	secret, to := "secret", "to"
	valid := hash.SHA1(secret + "from" + hash.SHA1(secret+to))

	good := messages.NewMessage(1, messages.ActionChatMessage, nil)
	good.To = to
	good.Ticket = valid
	assert.False(t, impl.authenticator.MessageInterceptor(cli, good), "valid ticket must pass")

	bad := messages.NewMessage(1, messages.ActionChatMessage, nil)
	bad.To = to
	bad.Ticket = hash.SHA1("wrong")
	assert.True(t, impl.authenticator.MessageInterceptor(cli, bad), "invalid ticket must be intercepted")

	// Non-delivery actions are not ticket-checked.
	other := messages.NewMessage(1, messages.ActionHeartbeat, nil)
	assert.False(t, impl.authenticator.MessageInterceptor(cli, other))
}
