package connector

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-gmessages/pkg/connector/gmdb"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func TestReloginPreservesExistingPortals(t *testing.T) {
	ctx := t.Context()
	log := zerolog.Nop()
	db, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "bridge.db"), "sqlite3-fk-wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	connector := &GMConnector{}
	br := &bridgev2.Bridge{DB: database.New("", connector.GetDBMetaTypes(), db), BackgroundCtx: ctx}
	connector.br = br
	connector.DB = gmdb.New("", db, log)
	require.NoError(t, br.DB.Upgrade(ctx))
	require.NoError(t, connector.DB.Upgrade(ctx))
	user := &database.User{MXID: "@test:example.com"}
	require.NoError(t, br.DB.User.Insert(ctx, user))

	googleSession := libgm.NewAuthData()
	googleSession.DestRegID = uuid.New()
	metadata := &UserLoginMetadata{IDPrefix: "1", Session: googleSession, SelfParticipantIDs: []string{"1"}}
	login := &bridgev2.UserLogin{Bridge: br, UserLogin: &database.UserLogin{
		ID:         "user@example.com/1795647516394",
		UserMXID:   user.MXID,
		RemoteName: "user@example.com",
		Metadata:   metadata,
	}}
	require.NoError(t, br.DB.UserLogin.Insert(ctx, login.UserLogin))
	require.NoError(t, connector.LoadUserLogin(ctx, login))
	old := login.Client.(*GMClient)
	portalKey := old.MakePortalKey("9")
	require.NoError(t, br.DB.Portal.Insert(ctx, &database.Portal{PortalKey: portalKey, MXID: "!existing:example.com"}))
	_, err = br.DB.UserPortal.GetOrCreate(ctx, login.UserLogin, portalKey)
	require.NoError(t, err)

	qrSession := libgm.NewAuthData()
	qrSession.Mobile = &gmproto.Device{SourceID: "qr-phone"}
	qrSession.Browser = &gmproto.Device{SourceID: "qr-browser"}
	qrSession.TachyonAuthToken = []byte("qr-token")

	// A failed database write must leave the old session available for another attempt.
	_, err = db.Exec(ctx, `CREATE TRIGGER reject_relogin BEFORE UPDATE ON user_login BEGIN SELECT RAISE(ABORT, 'test failure'); END`)
	require.NoError(t, err)
	_, err = old.replaceLoginSession(ctx, qrSession, true, "qr-phone", "")
	require.ErrorContains(t, err, "failed to save replacement login session")
	require.Same(t, old, login.Client)
	require.Same(t, metadata, login.Metadata)
	_, err = db.Exec(ctx, `DROP TRIGGER reject_relogin`)
	require.NoError(t, err)

	updated, err := old.replaceLoginSession(ctx, qrSession, true, "qr-phone", "")
	require.NoError(t, err)
	require.Same(t, login, updated)
	next := login.Client.(*GMClient)
	require.NotSame(t, old, next)
	require.False(t, old.sessionSave.running())
	require.Equal(t, portalKey, next.MakePortalKey("9"))
	require.Same(t, qrSession, next.Client.AuthData)
	require.Equal(t, "user@example.com", login.RemoteName)

	_, err = old.replaceLoginSession(ctx, qrSession, true, "qr-phone", "")
	require.ErrorIs(t, err, bridgev2.ErrLoginChangedConcurrently)
	_, err = next.replaceLoginSession(ctx, qrSession, true, "different-qr-phone", "")
	require.ErrorIs(t, err, ErrPairDifferentPhone)
	_, err = next.replaceLoginSession(ctx, googleSession, false, "user@example.com/42", "")
	require.ErrorIs(t, err, ErrPairDifferentPhone)
	require.Same(t, next, login.Client)

	row, err := br.DB.UserLogin.GetByID(ctx, login.ID)
	require.NoError(t, err)
	saved := row.Metadata.(*UserLoginMetadata)
	require.Equal(t, "1", saved.IDPrefix)
	require.Equal(t, "qr-phone", saved.QRPhoneID)
	require.Equal(t, string(login.ID), saved.GooglePhoneID)
	require.Equal(t, []string{"1"}, saved.SelfParticipantIDs)
	require.Equal(t, []byte("qr-token"), saved.Session.TachyonAuthToken)
	portal, err := br.DB.Portal.GetByKey(ctx, portalKey)
	require.NoError(t, err)
	require.Equal(t, "!existing:example.com", string(portal.MXID))
	association, err := br.DB.UserPortal.Get(ctx, row, portalKey)
	require.NoError(t, err)
	require.NotNil(t, association)
	logins, err := br.DB.UserLogin.GetAllForUser(ctx, user.MXID)
	require.NoError(t, err)
	require.Len(t, logins, 1)
}

func TestReloginRejectsAnotherUsersLogin(t *testing.T) {
	user := &bridgev2.User{User: &database.User{MXID: "@test:example.com"}}
	override := &bridgev2.UserLogin{UserLogin: &database.UserLogin{UserMXID: "@other:example.com"}}
	_, err := (&QRLoginProcess{User: user}).StartWithOverride(context.Background(), override)
	require.ErrorContains(t, err, "your own login")
	_, err = (&GoogleLoginProcess{User: user}).StartWithOverride(context.Background(), override)
	require.ErrorContains(t, err, "your own login")
}
