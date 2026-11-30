package connector

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func googleSession(cookie string) *libgm.AuthData {
	session := libgm.NewAuthData()
	session.DestRegID = uuid.New()
	session.Mobile = &gmproto.Device{SourceID: "user@example.com"}
	session.Browser = &gmproto.Device{SourceID: "google-browser"}
	session.TachyonAuthToken = []byte("google-token")
	session.PairingID = uuid.New()
	session.SetCookies(map[string]string{"SID": cookie})
	return session
}

func (f *reloginFixture) waitUnpaired(n int) []*libgm.AuthData {
	f.t.Helper()
	require.Eventually(f.t, func() bool { return len(f.unpairedSessions()) >= n }, time.Second, time.Millisecond)
	// Revoking happens at most once per pairing, so no more may follow.
	time.Sleep(10 * time.Millisecond)
	unpaired := f.unpairedSessions()
	require.Len(f.t, unpaired, n)
	return unpaired
}

// The first switch between pairing methods asks for confirmation before it shows the QR code (or asks for
// cookies), and the confirmed pairing's phone ID verifies later re-logins.
func TestFirstSwitchAsksBeforePairing(t *testing.T) {
	t.Run("QR asks before showing the code", func(t *testing.T) {
		f := newReloginFixture(t)
		ql := &QRLoginProcess{Main: f.connector, User: f.user}
		step, err := ql.StartWithOverride(f.ctx, f.login)
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeUserInput, step.Type)
		require.Equal(t, LoginStepIDConfirmSwitch, step.StepID)
		require.Contains(t, step.Instructions.Text, testGoogleLoginID)
		require.Contains(t, step.Instructions.Text, "QR code")
		require.Nil(t, ql.Client, "nothing may be paired before the confirmation")

		_, err = ql.SubmitUserInput(f.ctx, map[string]string{confirmSwitchFieldID: "cancel"})
		require.ErrorIs(t, err, ErrReloginCancelled)
		require.Same(t, f.old, f.login.Client)
		require.Empty(t, f.unpairedSessions())
	})
	t.Run("same method doesn't ask", func(t *testing.T) {
		f := newReloginFixture(t)
		step, err := (&GoogleLoginProcess{Main: f.connector, User: f.user}).StartWithOverride(f.ctx, f.login)
		require.NoError(t, err)
		require.Equal(t, LoginStepIDGoogle, step.StepID)
	})
	t.Run("Google asks for a QR login", func(t *testing.T) {
		f := newReloginFixture(t)
		_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
		require.NoError(t, err)
		f.metadata.GooglePhoneID = ""
		f.login.ID = "qr-original"
		step, err := (&GoogleLoginProcess{Main: f.connector, User: f.user}).StartWithOverride(f.ctx, f.login)
		require.NoError(t, err)
		require.Equal(t, LoginStepIDConfirmSwitch, step.StepID)
		require.Contains(t, step.Instructions.Text, "Google account")
	})
	t.Run("confirmed switch records the phone", func(t *testing.T) {
		f := newReloginFixture(t)
		session := qrSession("qr-phone")
		step, err := f.connector.finishLogin(f.ctx, f.user, f.pairing(session), f.old, true, true, "qr-phone", "")
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeComplete, step.Type)
		require.Equal(t, f.login.ID, step.CompleteParams.UserLoginID)
		require.Equal(t, "qr-phone", f.savedMetadata().QRPhoneID)
		require.Empty(t, f.unpairedSessions())

		// The next QR re-login is checked against the recorded phone ID without asking.
		next := f.login.Client.(*GMClient)
		require.False(t, next.needsSwitchConfirmation(true))
		other := qrSession("other-phone")
		_, err = f.connector.finishLogin(f.ctx, f.user, f.pairing(other), next, false, true, "other-phone", "")
		require.ErrorIs(t, err, ErrPairDifferentPhone)
		require.Same(t, other, f.waitUnpaired(1)[0])
		require.Same(t, next, f.login.Client)
	})
	t.Run("unconfirmed switch is refused", func(t *testing.T) {
		f := newReloginFixture(t)
		session := qrSession("qr-phone")
		_, err := f.connector.finishLogin(f.ctx, f.user, f.pairing(session), f.old, false, true, "qr-phone", "")
		require.ErrorIs(t, err, ErrPhoneNotVerified)
		require.Same(t, session, f.waitUnpaired(1)[0])
		require.Same(t, f.old, f.login.Client)
	})
}

// Finding 4: a pairing that was made but never stored is removed from the phone exactly once, also when the
// re-login is cancelled before it's stored.
func TestCancelledReloginRevokesPairingOnce(t *testing.T) {
	f := newReloginFixture(t)
	ctx, cancel := context.WithCancel(f.ctx)
	cancel()
	session := qrSession("qr-phone")
	_, err := f.connector.finishLogin(ctx, f.user, f.pairing(session), f.old, true, true, "qr-phone", "")
	require.ErrorIs(t, err, context.Canceled)
	require.Same(t, session, f.waitUnpaired(1)[0])
	require.Same(t, f.old, f.login.Client)
	require.Empty(t, f.savedMetadata().QRPhoneID)

	staged := &stagedPairing{session: session}
	staged.keep()
	staged.revoke(f.connector, f.user.Log)
	staged.revoke(f.connector, f.user.Log)
	require.Len(t, f.unpairedSessions(), 1, "a kept pairing was revoked")
}

// Finding 1: a plain login of a phone whose ID is an existing login's ID replaces that login's session in
// place instead of going through bridgev2's NewLogin, and a late invalidation from the old client can't drop
// the new credentials.
func TestPlainLoginOfExistingIDSwapsInPlace(t *testing.T) {
	f := newReloginFixture(t)
	oldSession := f.metadata.Session
	session := googleSession("new-cookie")
	step, err := f.connector.finishLogin(f.ctx, f.user, f.pairing(session), nil, false, false, testGoogleLoginID, "user@example.com")
	require.NoError(t, err)
	require.Equal(t, bridgev2.LoginStepTypeComplete, step.Type)
	require.Equal(t, f.login.ID, step.CompleteParams.UserLoginID)
	next := f.login.Client.(*GMClient)
	require.NotSame(t, f.old, next)
	require.True(t, f.old.replaced.Load())
	require.Same(t, f.metadata, f.login.Metadata, "the metadata object must stay the same")
	require.Same(t, session, f.metadata.Session)
	require.Empty(t, f.unpairedSessions())

	state := status.BridgeState{StateEvent: status.StateBadCredentials, Error: GMLoggedOut401}
	// The old client's invalidation, queued before the swap.
	f.old.invalidateSession(f.ctx, sessionRef{session: oldSession}, state, false, true)
	// The same invalidation reaching the new client, e.g. through a forwarded call.
	next.invalidateSession(f.ctx, sessionRef{session: oldSession}, state, false, true)
	require.True(t, session.HasCookies())
	require.Equal(t, "new-cookie", f.savedMetadata().Session.Cookies["SID"])

	require.True(t, newLoginParams().DontReuseExisting, "NewLogin must not reuse an existing login")
}

// Finding 2: an explicit re-login can't claim a phone that belongs to another login, and two re-logins
// claiming the same new phone at once can't both win.
func TestExplicitReloginChecksPhoneOwnership(t *testing.T) {
	t.Run("owned phones", func(t *testing.T) {
		f := newReloginFixture(t)
		f.addLogin(f.user.MXID, "own-qr-login", "own-qr-phone")
		f.addLogin("@other:example.com", "other-qr-login", "other-qr-phone")

		_, err := f.connector.finishLogin(f.ctx, f.user, f.pairing(qrSession("own-qr-phone")), f.old, true, true, "own-qr-phone", "")
		require.ErrorIs(t, err, ErrPhoneOfAnotherLogin)
		_, err = f.connector.finishLogin(f.ctx, f.user, f.pairing(qrSession("other-qr-login")), f.old, true, true, "other-qr-login", "")
		require.ErrorIs(t, err, ErrPhoneOfAnotherUser)
		_, err = f.connector.finishLogin(f.ctx, f.user, f.pairing(qrSession("other-qr-phone")), f.old, true, true, "other-qr-phone", "")
		require.ErrorIs(t, err, ErrPhoneOfAnotherUser)
		f.waitUnpaired(3)
		require.Same(t, f.old, f.login.Client)
		require.Empty(t, f.savedMetadata().QRPhoneID)
	})
	t.Run("concurrent claims", func(t *testing.T) {
		f := newReloginFixture(t)
		second := f.addLogin(f.user.MXID, "user2@example.com/1", "")
		second.Metadata.(*UserLoginMetadata).QRPhoneID = ""
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, previous := range []*GMClient{f.old, second.Client.(*GMClient)} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[i] = f.connector.finishLogin(f.ctx, f.user, f.pairing(qrSession("new-phone")), previous, true, true, "new-phone", "")
			}()
		}
		wg.Wait()
		failed := 0
		for _, err := range errs {
			if err != nil {
				require.ErrorIs(t, err, ErrPhoneOfAnotherLogin)
				failed++
			}
		}
		require.Equal(t, 1, failed, "exactly one re-login may claim the phone")
	})
}

// Finding 3: cookies that changed since Google rejected them are kept, and the login reconnects to check
// them instead.
func TestCookieInvalidationRechecksCookieVersion(t *testing.T) {
	f := newReloginFixture(t)
	session := googleSession("old-cookie")
	_, err := f.old.replaceLoginSession(f.ctx, session, false, "", "", true)
	require.NoError(t, err)
	next := f.login.Client.(*GMClient)
	rejected := session.CookiesVersion()
	session.SetCookies(map[string]string{"SID": "rotated-cookie"})

	exhausted := errors.Join(libgm.ErrAuthRecoveryExhausted, &libgm.CookiesRejectedError{Version: rejected})
	require.True(t, next.invalidateSessionIfCredentialError(f.ctx, exhausted))
	require.Eventually(t, func() bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		return len(f.connects) == 2
	}, time.Second, time.Millisecond, "the login didn't reconnect")
	require.True(t, session.HasCookies())

	current := errors.Join(libgm.ErrAuthRecoveryExhausted, &libgm.CookiesRejectedError{Version: session.CookiesVersion()})
	require.True(t, next.invalidateSessionIfCredentialError(f.ctx, current))
	require.Eventually(t, func() bool { return !session.HasCookies() }, time.Second, time.Millisecond)
}

// Finding 7: a re-login cancelled while the old session's events drain doesn't store the swap.
func TestSwapCancelledWhileDrainingEventsDoesNotCommit(t *testing.T) {
	f := newReloginFixture(t)
	f.old.eventLock.RLock()
	ctx, cancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() {
		_, err := f.old.replaceLoginSession(ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
		done <- err
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	f.old.eventLock.RUnlock()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Same(t, f.old, f.login.Client)
	require.False(t, f.old.replaced.Load())
	require.Empty(t, f.savedMetadata().QRPhoneID)
	require.NotEqual(t, []byte("qr-token"), f.metadata.Session.TachyonAuthToken)
}

// Finding 7: a full save of the login row (as bridgev2 does when it creates the space room) after the swap
// writes the new session, and a save that raced with the swap is repaired by the new client.
func TestFullRowSaveAfterSwapKeepsNewSession(t *testing.T) {
	withSessionSaveDelay(t, 10*time.Millisecond)
	f := newReloginFixture(t)
	staleRow := *f.login.UserLogin
	staleMeta := &UserLoginMetadata{IDPrefix: "1", Session: f.metadata.Session}
	staleRow.Metadata = staleMeta

	_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
	require.NoError(t, err)
	require.NoError(t, f.login.Save(f.ctx))
	require.Equal(t, []byte("qr-token"), f.savedMetadata().Session.TachyonAuthToken)

	// A save that read the row before the swap and wrote it after.
	require.NoError(t, f.br.DB.UserLogin.Update(f.ctx, &staleRow))
	require.Empty(t, f.savedMetadata().QRPhoneID)
	require.Eventually(t, func() bool {
		return f.savedMetadata().QRPhoneID == "qr-phone"
	}, time.Second, 5*time.Millisecond, "the new client didn't save the login again")
	require.Equal(t, []byte("qr-token"), f.savedMetadata().Session.TachyonAuthToken)
}

// Third review, finding 2: cookies that a response still in flight installs while the invalidation
// disconnects (the session saver flushes before libgm's session ends) aren't dropped: the cookie version is
// compared once libgm can't change the cookies any more.
func TestCookieInvalidationKeepsCookiesRotatedWhileDisconnecting(t *testing.T) {
	f := newReloginFixture(t)
	session := googleSession("old-cookie")
	_, err := f.old.replaceLoginSession(f.ctx, session, false, "", "", true)
	require.NoError(t, err)
	next := f.login.Client.(*GMClient)
	rejected := session.CookiesVersion()
	// A save is pending, so disconnecting flushes it first. Holding the login's row lock keeps it there.
	next.scheduleSessionSave("test")
	rowLock := f.connector.loginLock(f.login.ID)
	rowLock.Lock()
	exhausted := errors.Join(libgm.ErrAuthRecoveryExhausted, &libgm.CookiesRejectedError{Version: rejected})
	require.True(t, next.invalidateSessionIfCredentialError(f.ctx, exhausted))
	require.Eventually(t, func() bool {
		if next.sessionSave.lock.TryLock() {
			next.sessionSave.lock.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond, "the invalidation didn't flush the pending save")
	// A response still in flight installs working cookies before libgm's session ends.
	session.SetCookies(map[string]string{"SID": "rotated-cookie"})
	rowLock.Unlock()

	require.Eventually(t, func() bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		return len(f.connects) == 2
	}, time.Second, time.Millisecond, "the login didn't reconnect")
	require.True(t, session.HasCookies())
	require.Equal(t, "rotated-cookie", f.savedMetadata().Session.Cookies["SID"])
}

// Third review, finding 3: an invalidation raised with the connection's context (as the paired-phone check
// does) is saved, although disconnecting cancels that context, so a restart doesn't load the old pairing.
func TestInvalidationWithConnectionContextIsSaved(t *testing.T) {
	f := newReloginFixture(t)
	session := googleSession("cookie")
	_, err := f.old.replaceLoginSession(f.ctx, session, false, "", "", true)
	require.NoError(t, err)
	next := f.login.Client.(*GMClient)
	require.True(t, f.savedMetadata().Session.HasPairing())
	ctx := next.sessionContext()
	require.NoError(t, ctx.Err())

	next.invalidateSession(ctx, sessionRef{session: session}, status.BridgeState{
		StateEvent: status.StateBadCredentials,
		Error:      GMPairedPhoneGone,
		UserAction: status.UserActionRelogin,
	}, true, false)
	require.Error(t, ctx.Err(), "the invalidation didn't end the connection")
	require.False(t, f.savedMetadata().Session.HasPairing(), "the dropped pairing wasn't saved")
}

// Fourth review, finding 1: cookies that a response still in flight installs after the disconnect stopped the
// session saver (so their cookie update event is dropped) but before libgm's session ended are saved before
// the login reconnects, so a restart doesn't load the rejected ones.
func TestCookieInvalidationSavesCookiesRotatedAfterSaverStopped(t *testing.T) {
	f := newReloginFixture(t)
	session := googleSession("old-cookie")
	_, err := f.old.replaceLoginSession(f.ctx, session, false, "", "", true)
	require.NoError(t, err)
	next := f.login.Client.(*GMClient)
	rejected := session.CookiesVersion()
	// The saver is stopped (flushing the pending save of the old cookies), then a response installs new ones.
	next.stopSessionSave()
	require.Equal(t, "old-cookie", f.savedMetadata().Session.Cookies["SID"])
	session.SetCookies(map[string]string{"SID": "rotated-cookie"})
	next.scheduleSessionSave("cookies updated")

	exhausted := errors.Join(libgm.ErrAuthRecoveryExhausted, &libgm.CookiesRejectedError{Version: rejected})
	require.True(t, next.invalidateSessionIfCredentialError(f.ctx, exhausted))
	require.Eventually(t, func() bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		return len(f.connects) == 2
	}, time.Second, time.Millisecond, "the login didn't reconnect")
	require.Equal(t, "rotated-cookie", f.savedMetadata().Session.Cookies["SID"])
}
