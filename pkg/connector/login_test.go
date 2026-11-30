package connector

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-gmessages/pkg/connector/gmdb"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

const testGoogleLoginID = "user@example.com/1795647516394"

type reloginFixture struct {
	t         *testing.T
	ctx       context.Context
	db        *dbutil.Database
	br        *bridgev2.Bridge
	connector *GMConnector
	user      *bridgev2.User
	login     *bridgev2.UserLogin
	old       *GMClient
	metadata  *UserLoginMetadata
	portalKey networkid.PortalKey

	lock     sync.Mutex
	sims     []*gmproto.SIMCard
	unpaired []*libgm.AuthData
	connects []*GMClient
}

func sim(participantID, number string) *gmproto.SIMCard {
	return &gmproto.SIMCard{
		SIMParticipant: &gmproto.SIMParticipant{ID: participantID},
		SIMData:        &gmproto.SIMData{InternationalPhoneNumber: number, FormattedPhoneNumber: number},
	}
}

// newReloginFixture sets up a Google account login with one portal and two known SIMs, like the owner's.
func newReloginFixture(t *testing.T) *reloginFixture {
	f := &reloginFixture{t: t, ctx: t.Context()}
	log := zerolog.Nop()
	db, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "bridge.db"), "sqlite3-fk-wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	f.db = db
	f.connector = &GMConnector{}
	f.connector.testHooks = &testHooks{
		probeSIMs: func(ctx context.Context, session *libgm.AuthData) ([]*gmproto.SIMCard, error) {
			f.lock.Lock()
			defer f.lock.Unlock()
			return f.sims, nil
		},
		unpair: func(session *libgm.AuthData) {
			f.lock.Lock()
			f.unpaired = append(f.unpaired, session)
			f.lock.Unlock()
		},
		connect: func(gc *GMClient) {
			f.lock.Lock()
			f.connects = append(f.connects, gc)
			f.lock.Unlock()
		},
	}
	f.br = &bridgev2.Bridge{DB: database.New("", f.connector.GetDBMetaTypes(), db), BackgroundCtx: f.ctx}
	f.connector.br = f.br
	f.connector.DB = gmdb.New("", db, log)
	require.NoError(t, f.br.DB.Upgrade(f.ctx))
	require.NoError(t, f.connector.DB.Upgrade(f.ctx))
	dbUser := &database.User{MXID: "@test:example.com"}
	require.NoError(t, f.br.DB.User.Insert(f.ctx, dbUser))
	f.user = &bridgev2.User{User: dbUser}

	googleSession := libgm.NewAuthData()
	googleSession.DestRegID = uuid.New()
	f.metadata = &UserLoginMetadata{
		IDPrefix:           "1",
		Session:            googleSession,
		SelfParticipantIDs: []string{"1"},
		SIMMetadata: map[string]*gmproto.SIMCard{
			"1": sim("1", "+43 664 1234567"),
			"2": sim("2", "+43 676 7654321"),
		},
	}
	f.login = &bridgev2.UserLogin{Bridge: f.br, UserLogin: &database.UserLogin{
		ID:         testGoogleLoginID,
		UserMXID:   dbUser.MXID,
		RemoteName: "user@example.com",
		Metadata:   f.metadata,
	}}
	require.NoError(t, f.br.DB.UserLogin.Insert(f.ctx, f.login.UserLogin))
	require.NoError(t, f.connector.LoadUserLogin(f.ctx, f.login))
	f.old = f.login.Client.(*GMClient)
	f.portalKey = f.old.MakePortalKey("9")
	require.NoError(t, f.br.DB.Portal.Insert(f.ctx, &database.Portal{PortalKey: f.portalKey, MXID: "!existing:example.com"}))
	_, err = f.br.DB.UserPortal.GetOrCreate(f.ctx, f.login.UserLogin, f.portalKey)
	require.NoError(t, err)
	return f
}

func qrSession(phoneID string) *libgm.AuthData {
	session := libgm.NewAuthData()
	session.Mobile = &gmproto.Device{SourceID: phoneID}
	session.Browser = &gmproto.Device{SourceID: "qr-browser"}
	session.TachyonAuthToken = []byte("qr-token")
	return session
}

func (f *reloginFixture) savedMetadata() *UserLoginMetadata {
	row, err := f.br.DB.UserLogin.GetByID(f.ctx, f.login.ID)
	require.NoError(f.t, err)
	require.NotNil(f.t, row)
	return row.Metadata.(*UserLoginMetadata)
}

func (f *reloginFixture) pending(session *libgm.AuthData, qr bool, phoneID string) *pendingRelogin {
	return &pendingRelogin{previous: f.login.Client.(*GMClient), session: session, qr: qr, phoneID: phoneID}
}

func (f *reloginFixture) unpairedSessions() []*libgm.AuthData {
	f.lock.Lock()
	defer f.lock.Unlock()
	return append([]*libgm.AuthData(nil), f.unpaired...)
}

func TestReloginPreservesExistingPortals(t *testing.T) {
	f := newReloginFixture(t)
	ctx, login, old := f.ctx, f.login, f.old
	session := qrSession("qr-phone")

	// The first QR pairing of a Google account login has no QR phone ID to compare with.
	_, err := old.replaceLoginSession(ctx, session, true, "qr-phone", "", false)
	require.ErrorIs(t, err, ErrPhoneNotVerified)
	require.Same(t, old, login.Client)

	// A failed database write must leave the old session available for another attempt.
	_, err = f.db.Exec(ctx, `CREATE TRIGGER reject_relogin BEFORE UPDATE ON user_login BEGIN SELECT RAISE(ABORT, 'test failure'); END`)
	require.NoError(t, err)
	_, err = old.replaceLoginSession(ctx, session, true, "qr-phone", "", true)
	require.ErrorContains(t, err, "failed to save replacement login session")
	require.Same(t, old, login.Client)
	require.Same(t, f.metadata, login.Metadata)
	require.False(t, old.replaced.Load())
	_, err = f.db.Exec(ctx, `DROP TRIGGER reject_relogin`)
	require.NoError(t, err)

	updated, err := old.replaceLoginSession(ctx, session, true, "qr-phone", "", true)
	require.NoError(t, err)
	require.Same(t, login, updated)
	next := login.Client.(*GMClient)
	require.NotSame(t, old, next)
	require.Equal(t, []*GMClient{next}, f.connects, "the replacement wasn't connected")
	require.False(t, old.sessionSave.running())
	require.Equal(t, f.portalKey, next.MakePortalKey("9"))
	require.Same(t, session, next.Client.AuthData)
	require.Equal(t, "user@example.com", login.RemoteName)

	_, err = old.replaceLoginSession(ctx, session, true, "qr-phone", "", true)
	require.ErrorIs(t, err, bridgev2.ErrLoginChangedConcurrently)
	_, err = next.replaceLoginSession(ctx, session, true, "different-qr-phone", "", true)
	require.ErrorIs(t, err, ErrPairDifferentPhone)
	_, err = next.replaceLoginSession(ctx, libgm.NewAuthData(), false, "user@example.com/42", "", true)
	require.ErrorIs(t, err, ErrPairDifferentPhone)
	require.Same(t, next, login.Client)

	saved := f.savedMetadata()
	require.Equal(t, "1", saved.IDPrefix)
	require.Equal(t, "qr-phone", saved.QRPhoneID)
	require.Equal(t, string(login.ID), saved.GooglePhoneID)
	require.Equal(t, []string{"1"}, saved.SelfParticipantIDs)
	require.Equal(t, []byte("qr-token"), saved.Session.TachyonAuthToken)
	portal, err := f.br.DB.Portal.GetByKey(ctx, f.portalKey)
	require.NoError(t, err)
	require.Equal(t, "!existing:example.com", string(portal.MXID))
	association, err := f.br.DB.UserPortal.Get(ctx, login.UserLogin, f.portalKey)
	require.NoError(t, err)
	require.NotNil(t, association)
	logins, err := f.br.DB.UserLogin.GetAllForUser(ctx, f.user.MXID)
	require.NoError(t, err)
	require.Len(t, logins, 1)
}

// Finding 1: the first QR pairing of a Google account login is checked against the SIM phone numbers the
// bridge knows, so another phone can't take over the login's rooms.
func TestFirstCrossFlowReloginChecksPhoneSIMs(t *testing.T) {
	t.Run("same phone", func(t *testing.T) {
		f := newReloginFixture(t)
		// The same phone, reporting its numbers in another format and one SIM in another slot.
		f.sims = []*gmproto.SIMCard{sim("5", "+436641234567"), sim("6", "")}
		step, err := f.connector.finishRelogin(f.ctx, f.pending(qrSession("qr-phone"), true, "qr-phone"))
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeComplete, step.Type)
		require.Equal(t, f.login.ID, step.CompleteParams.UserLoginID)
		require.NotSame(t, f.old, f.login.Client)
		require.Equal(t, "qr-phone", f.savedMetadata().QRPhoneID)
	})
	t.Run("other phone", func(t *testing.T) {
		f := newReloginFixture(t)
		f.sims = []*gmproto.SIMCard{sim("1", "+43 699 0000000")}
		session := qrSession("other-phone")
		_, err := f.connector.finishRelogin(f.ctx, f.pending(session, true, "other-phone"))
		require.ErrorIs(t, err, ErrPairDifferentPhone)
		require.Same(t, f.old, f.login.Client)
		require.Empty(t, f.savedMetadata().QRPhoneID)
		require.Eventually(t, func() bool { return len(f.unpairedSessions()) == 1 }, time.Second, time.Millisecond)
		require.Same(t, session, f.unpairedSessions()[0])
	})
	t.Run("unknown asks for confirmation", func(t *testing.T) {
		f := newReloginFixture(t)
		f.sims = nil
		pending := f.pending(qrSession("qr-phone"), true, "qr-phone")
		step, err := f.connector.finishRelogin(f.ctx, pending)
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeUserInput, step.Type)
		require.Equal(t, LoginStepIDConfirmPhone, step.StepID)
		require.Contains(t, step.Instructions.Text, testGoogleLoginID)
		require.Same(t, f.old, f.login.Client)

		step, err = f.connector.submitPhoneConfirmation(f.ctx, pending, map[string]string{confirmPhoneFieldID: "confirm"})
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeComplete, step.Type)
		require.NotSame(t, f.old, f.login.Client)
		require.Equal(t, "qr-phone", f.savedMetadata().QRPhoneID)
	})
	t.Run("cancelled confirmation", func(t *testing.T) {
		f := newReloginFixture(t)
		f.sims = nil
		pending := f.pending(qrSession("qr-phone"), true, "qr-phone")
		_, err := f.connector.finishRelogin(f.ctx, pending)
		require.NoError(t, err)
		_, err = f.connector.submitPhoneConfirmation(f.ctx, pending, map[string]string{confirmPhoneFieldID: "cancel"})
		require.ErrorIs(t, err, ErrReloginCancelled)
		require.Same(t, f.old, f.login.Client)
		require.Eventually(t, func() bool { return len(f.unpairedSessions()) == 1 }, time.Second, time.Millisecond)
	})
	t.Run("known QR phone skips the check", func(t *testing.T) {
		f := newReloginFixture(t)
		f.metadata.QRPhoneID = "qr-phone"
		f.sims = []*gmproto.SIMCard{sim("1", "+43 699 0000000")}
		step, err := f.connector.finishRelogin(f.ctx, f.pending(qrSession("qr-phone"), true, "qr-phone"))
		require.NoError(t, err)
		require.Equal(t, bridgev2.LoginStepTypeComplete, step.Type)
	})
}

func TestComparePhoneSIMs(t *testing.T) {
	known := []*gmproto.SIMCard{sim("1", "+43 664 1234567"), sim("2", "+43 676 7654321")}
	require.Equal(t, phoneMatches, comparePhoneSIMs(known, []*gmproto.SIMCard{sim("9", "+43 676 765 43 21")}))
	require.Equal(t, phoneDiffers, comparePhoneSIMs(known, []*gmproto.SIMCard{sim("1", "+43 699 0000000")}))
	require.Equal(t, phoneUnknown, comparePhoneSIMs(known, []*gmproto.SIMCard{sim("1", "")}))
	require.Equal(t, phoneUnknown, comparePhoneSIMs(nil, known))
	// Short codes aren't an identity.
	require.Equal(t, phoneUnknown, comparePhoneSIMs([]*gmproto.SIMCard{sim("1", "112")}, []*gmproto.SIMCard{sim("1", "112")}))
}

// Finding 3: a re-login must not report success for a login that was deleted or is being deleted.
func TestReloginFailsForDeletedLogin(t *testing.T) {
	t.Run("row deleted", func(t *testing.T) {
		f := newReloginFixture(t)
		require.NoError(t, f.br.DB.UserLogin.Delete(f.ctx, f.login.ID))
		_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
		require.ErrorIs(t, err, bridgev2.ErrLoginChangedConcurrently)
		require.Same(t, f.old, f.login.Client)
		require.Same(t, f.metadata, f.login.Metadata)
		require.False(t, f.old.replaced.Load())
		require.Empty(t, f.connects)
	})
	t.Run("deletion in progress", func(t *testing.T) {
		f := newReloginFixture(t)
		// bridgev2 disconnects the client before deleting the login.
		f.old.Disconnect()
		_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
		require.ErrorIs(t, err, bridgev2.ErrLoginChangedConcurrently)
		require.Same(t, f.old, f.login.Client)
		require.Empty(t, f.savedMetadata().QRPhoneID)
	})
	t.Run("deleted after the swap", func(t *testing.T) {
		f := newReloginFixture(t)
		_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
		require.NoError(t, err)
		next := f.login.Client.(*GMClient)
		// bridgev2 may still disconnect the old client it read before the swap: that reaches the new one.
		f.old.Disconnect()
		next.sessionLock.Lock()
		stopped := next.stopped
		next.sessionLock.Unlock()
		require.True(t, stopped)
		require.False(t, next.connectAfterReplace(f.ctx))
	})
}

// Finding 4: once replaced, the old client can't write the login or reactivate its session.
func TestReplacedClientCannotActOnLogin(t *testing.T) {
	f := newReloginFixture(t)
	f.old.Connect(f.ctx)
	oldScope := f.old.sessionContext()
	require.NoError(t, oldScope.Err())
	_, _, gen, res := f.old.reactivate.takeover(time.Now(), time.Hour)
	require.Equal(t, reactivateScheduled, res)

	_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
	require.NoError(t, err)
	require.Error(t, oldScope.Err(), "the old session's work wasn't cancelled")
	require.False(t, f.old.reactivate.current(gen), "an auto-reactivation of the old session is still current")

	// The paired-phone check writes through saveLogin, which a replaced client can't use any more.
	f.old.Meta.PhoneCheckedAt = jsontime.UnixNow()
	f.old.Meta.Session = libgm.NewAuthData()
	require.NoError(t, f.old.saveLogin(f.ctx))
	saved := f.savedMetadata()
	require.Equal(t, []byte("qr-token"), saved.Session.TachyonAuthToken)
	require.Equal(t, "qr-phone", saved.QRPhoneID)
}

// Finding 6: once a login moved to QR, logging in with QR again finds it instead of creating a second login,
// and a phone that belongs to another user's login is refused instead of deleting that login.
func TestLoginForPhoneResolvesAliasesAndOwnership(t *testing.T) {
	f := newReloginFixture(t)
	_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
	require.NoError(t, err)

	match, err := f.connector.loginIDForPhone(f.ctx, f.user, true, "qr-phone")
	require.NoError(t, err)
	require.Equal(t, f.login.ID, match)
	match, err = f.connector.loginIDForPhone(f.ctx, f.user, false, testGoogleLoginID)
	require.NoError(t, err)
	require.Empty(t, match, "the login's own ID is left to NewLogin")
	match, err = f.connector.loginIDForPhone(f.ctx, f.user, false, "USER@example.com/1795647516394")
	require.NoError(t, err)
	require.Equal(t, f.login.ID, match, "Google account emails are case-insensitive")
	match, err = f.connector.loginIDForPhone(f.ctx, f.user, true, "unrelated-phone")
	require.NoError(t, err)
	require.Empty(t, match)

	other := &bridgev2.User{User: &database.User{MXID: id.UserID("@other:example.com")}}
	_, err = f.connector.loginIDForPhone(f.ctx, other, true, "qr-phone")
	require.ErrorIs(t, err, ErrPhoneOfAnotherUser)
	_, err = f.connector.loginIDForPhone(f.ctx, other, false, testGoogleLoginID)
	require.ErrorIs(t, err, ErrPhoneOfAnotherUser)
}

// Finding 8: when Google keeps rejecting a QR pairing, the pairing is dropped, so the login no longer looks
// logged in, while the phone identity for re-login stays.
func TestQRAuthExhaustionDropsPairing(t *testing.T) {
	f := newReloginFixture(t)
	_, err := f.old.replaceLoginSession(f.ctx, qrSession("qr-phone"), true, "qr-phone", "", true)
	require.NoError(t, err)
	next := f.login.Client.(*GMClient)
	require.True(t, next.IsLoggedIn())

	require.True(t, next.invalidateSessionIfCredentialError(f.ctx, libgm.ErrAuthRecoveryExhausted))
	require.Eventually(t, func() bool {
		next.sessionLock.Lock()
		defer next.sessionLock.Unlock()
		return next.Client == nil
	}, time.Second, time.Millisecond)
	require.False(t, next.IsLoggedIn())
	saved := f.savedMetadata()
	require.False(t, saved.Session.HasPairing())
	require.Nil(t, saved.Session.TachyonAuthToken)
	require.Equal(t, "qr-phone", saved.QRPhoneID)
	require.Equal(t, testGoogleLoginID, saved.GooglePhoneID)
	require.Len(t, saved.SIMMetadata, 2)
	require.Equal(t, phoneMatches, comparePhoneSIMs(saved.GetSIMs(), []*gmproto.SIMCard{sim("1", "+436641234567")}))
}

func TestReloginRejectsAnotherUsersLogin(t *testing.T) {
	user := &bridgev2.User{User: &database.User{MXID: "@test:example.com"}}
	override := &bridgev2.UserLogin{UserLogin: &database.UserLogin{UserMXID: "@other:example.com"}}
	_, err := (&QRLoginProcess{User: user}).StartWithOverride(context.Background(), override)
	require.ErrorContains(t, err, "your own login")
	_, err = (&GoogleLoginProcess{User: user}).StartWithOverride(context.Background(), override)
	require.ErrorContains(t, err, "your own login")
	require.False(t, errors.Is(err, ErrPhoneOfAnotherUser))
}
