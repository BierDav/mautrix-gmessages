// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
)

// Re-login replaces the session of an existing login in place, so the login keeps its ID and portal ID
// prefix and the rooms stay the same. QR and Google account pairing report unrelated phone IDs, so a login
// remembers the ID of each method it was paired with (UserLoginMetadata.QRPhoneID and GooglePhoneID), and a
// new pairing must match it. The first re-login with the other method has no ID to compare with, so the
// bridge asks the user to confirm the switch before it shows the QR code or asks for cookies, and records
// the new pairing's phone ID for later re-logins.

var (
	ErrPhoneNotVerified = bridgev2.RespError{
		Err:        "The bridge couldn't verify that this is the phone of this login.",
		ErrCode:    "FI.MAU.GMESSAGES.PHONE_NOT_VERIFIED",
		StatusCode: http.StatusBadRequest,
	}
	ErrPhoneOfAnotherUser = bridgev2.RespError{
		Err:        "This phone is logged in to the bridge by another Matrix account. Log out there first.",
		ErrCode:    "FI.MAU.GMESSAGES.PHONE_OF_ANOTHER_USER",
		StatusCode: http.StatusConflict,
	}
	ErrPhoneOfAnotherLogin = bridgev2.RespError{
		Err:        "This phone already belongs to another of your logins. Use `relogin` with that login's ID instead.",
		ErrCode:    "FI.MAU.GMESSAGES.PHONE_OF_ANOTHER_LOGIN",
		StatusCode: http.StatusConflict,
	}
	ErrReloginCancelled = bridgev2.RespError{
		Err:        "Re-login cancelled. The login is unchanged.",
		ErrCode:    "FI.MAU.GMESSAGES.RELOGIN_CANCELLED",
		StatusCode: http.StatusBadRequest,
	}
)

const (
	LoginStepIDConfirmSwitch = "fi.mau.gmessages.confirm_switch"
	confirmSwitchFieldID     = "confirm"
	confirmSwitchValue       = "confirm"
	cancelSwitchValue        = "cancel"
)

// loginLock serializes writes of a login's database row between the clients of that login: a client that a
// re-login replaced must not write its metadata over the new session's.
func (gc *GMConnector) loginLock(id networkid.UserLoginID) *sync.Mutex {
	lock, _ := gc.loginLocks.LoadOrStore(id, &sync.Mutex{})
	return lock.(*sync.Mutex)
}

// saveLogin saves the login, unless a re-login replaced this client.
func (gc *GMClient) saveLogin(ctx context.Context) error {
	lock := gc.Main.loginLock(gc.UserLogin.ID)
	lock.Lock()
	defer lock.Unlock()
	if gc.replaced.Load() {
		zerolog.Ctx(ctx).Debug().Msg("Not saving the login from a client that a re-login replaced")
		return nil
	}
	return gc.UserLogin.Save(ctx)
}

func samePhoneID(known, phoneID string, qr bool) bool {
	if qr {
		return known == phoneID
	}
	return strings.EqualFold(known, phoneID)
}

// needsSwitchConfirmation reports whether a re-login of gc with the given pairing method has no phone ID to
// verify the new pairing against, so the user has to confirm it's the same phone.
func (gc *GMClient) needsSwitchConfirmation(qr bool) bool {
	return gc.Meta.knownPhoneID(gc.UserLogin.ID, qr) == ""
}

func confirmSwitchStep(ul *bridgev2.UserLogin, qr bool) *bridgev2.LoginStep {
	method := "Google account"
	if qr {
		method = "QR code"
	}
	return &bridgev2.LoginStep{
		Type:   bridgev2.LoginStepTypeUserInput,
		StepID: LoginStepIDConfirmSwitch,
		Instructions: msgStepConfirmSwitchInstructions.Render(map[string]any{
			"login_id": string(ul.ID),
			"method":   method,
		}),
		UserInputParams: &bridgev2.LoginUserInputParams{
			Fields: []bridgev2.LoginInputDataField{{
				Type:        bridgev2.LoginInputFieldTypeSelect,
				ID:          confirmSwitchFieldID,
				Name:        msgFieldConfirmSwitchName.Message(),
				Description: msgFieldConfirmSwitchDescription.Message(),
				Options: []bridgev2.LoginInputOption{
					{Value: confirmSwitchValue, Label: msgOptionConfirmSwitch.Message()},
					{Value: cancelSwitchValue, Label: msgOptionCancelSwitch.Message()},
				},
			}},
		},
	}
}

// checkSwitchConfirmation returns nil if the user confirmed the switch to a new pairing method.
func checkSwitchConfirmation(input map[string]string) error {
	if strings.TrimSpace(strings.ToLower(input[confirmSwitchFieldID])) != confirmSwitchValue {
		return ErrReloginCancelled
	}
	return nil
}

// stagedPairing is a pairing that was created on the phone but isn't stored in a login yet. If the login
// can't use it, it's removed from the phone, once.
type stagedPairing struct {
	session *libgm.AuthData
	once    sync.Once
}

// keep marks the pairing as stored in a login, so revoke does nothing.
func (sp *stagedPairing) keep() {
	sp.once.Do(func() {})
}

func (sp *stagedPairing) revoke(gc *GMConnector, log zerolog.Logger) {
	sp.once.Do(func() {
		if hooks := gc.testHooks; hooks != nil {
			hooks.unpair(sp.session)
			return
		}
		go func() {
			cli := libgm.NewClient(sp.session, nil, log.With().Str("component", "relogin unpair").Logger(), gc.br.GetHTTPClientSettings())
			ctx, cancel := context.WithTimeout(log.WithContext(gc.br.BackgroundCtx), 30*time.Second)
			defer cancel()
			if err := cli.Unpair(ctx); err != nil {
				log.Warn().Err(err).Msg("Failed to remove the unused pairing from the phone")
			}
			cli.Disconnect()
		}()
	})
}

// loginIDForPhone returns the ID of the login of user that phoneID belongs to, as its own ID or as the
// phone ID of a pairing it had, if any. It fails if the phone belongs to a login of another user. Callers
// that store the phone ID hold GMConnector.phoneClaimLock across the lookup and the write.
func (gc *GMConnector) loginIDForPhone(ctx context.Context, user *bridgev2.User, qr bool, phoneID string) (networkid.UserLoginID, error) {
	userIDs, err := gc.br.DB.UserLogin.GetAllUserIDsWithLogins(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to list logins: %w", err)
	}
	var match networkid.UserLoginID
	for _, userID := range userIDs {
		logins, err := gc.br.DB.UserLogin.GetAllForUser(ctx, userID)
		if err != nil {
			return "", fmt.Errorf("failed to list logins: %w", err)
		}
		for _, login := range logins {
			meta, _ := login.Metadata.(*UserLoginMetadata)
			if string(login.ID) != phoneID && (meta == nil || !samePhoneID(meta.knownPhoneID(login.ID, qr), phoneID, qr)) {
				continue
			} else if login.UserMXID != user.MXID {
				return "", ErrPhoneOfAnotherUser
			} else if match != "" && match != login.ID {
				return "", fmt.Errorf("phone %s belongs to both login %s and %s", phoneID, match, login.ID)
			}
			match = login.ID
		}
	}
	return match, nil
}

// reloginTarget returns the login a new pairing of phoneID goes into: previous for an explicit re-login, the
// login the phone already belongs to, or nil for a new login. It must be called with phoneClaimLock held.
func (gc *GMConnector) reloginTarget(ctx context.Context, user *bridgev2.User, previous *GMClient, qr bool, phoneID string) (*GMClient, error) {
	owner, err := gc.loginIDForPhone(ctx, user, qr, phoneID)
	if err != nil {
		return nil, err
	} else if previous != nil {
		if owner != "" && owner != previous.UserLogin.ID {
			return nil, ErrPhoneOfAnotherLogin
		}
		return previous, nil
	} else if owner == "" {
		return nil, nil
	}
	var ul *bridgev2.UserLogin
	if hooks := gc.testHooks; hooks != nil && hooks.loginByID != nil {
		ul = hooks.loginByID(owner)
	} else {
		ul, err = gc.br.GetExistingUserLoginByID(ctx, owner)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load login %s: %w", owner, err)
	} else if ul == nil {
		return nil, bridgev2.ErrLoginChangedConcurrently
	}
	return getReloginClient(user, ul)
}

const updateLoginSessionQuery = `
	UPDATE user_login SET remote_name=$4, metadata=$5
	WHERE bridge_id=$1 AND user_mxid=$2 AND id=$3
`

// replaceLoginSession swaps in a new session for this login in place, keeping its ID and portal prefix, and
// connects it. switchConfirmed says that the user confirmed the pairing belongs to the login's phone when
// there's no phone ID for this pairing method to compare with.
//
// It fails without changing anything if the login was deleted or is being deleted (bridgev2 disconnects
// the client before deleting it), if the database row is gone, or if ctx is cancelled before the swap is
// stored. If it returns an error together with the login, the swap was stored but the login was removed
// before the new session could connect.
func (gc *GMClient) replaceLoginSession(ctx context.Context, session *libgm.AuthData, qr bool, phoneID, remoteName string, switchConfirmed bool) (*bridgev2.UserLogin, error) {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	ul := gc.UserLogin
	if gc.replaced.Load() || gc.stopped || ul.Client != gc {
		return nil, bridgev2.ErrLoginChangedConcurrently
	}
	known := gc.Meta.knownPhoneID(ul.ID, qr)
	if phoneID != "" && known != "" && !samePhoneID(known, phoneID, qr) {
		return nil, ErrPairDifferentPhone
	} else if known == "" && !switchConfirmed {
		return nil, ErrPhoneNotVerified
	}
	next, err := gc.Main.newGMClient(ctx, ul, gc.Meta)
	if err != nil {
		return nil, err
	} else if err = ctx.Err(); err != nil {
		return nil, err
	}
	wasLoggedIn := gc.IsLoggedIn()
	if err = gc.commitReplacement(ctx, next, session, qr, phoneID, remoteName); err != nil {
		if wasLoggedIn {
			go gc.reconnect(ul.Log.WithContext(gc.Main.br.BackgroundCtx))
		}
		return nil, err
	}
	if !next.connectAfterReplace(ul.Log.WithContext(gc.Main.br.BackgroundCtx)) {
		return ul, fmt.Errorf("%w: the login was removed during the re-login", bridgev2.ErrLoginChangedConcurrently)
	}
	// Something that saved the whole login row while the swap was stored (such as bridgev2 creating the
	// login's space room) may have written the old session back. Save again shortly, from the new client.
	next.scheduleSessionSave("re-login")
	return ul, nil
}

// commitReplacement stops this client, puts the new session into the login's metadata and makes next the
// client of the login, in memory and in the database. The metadata object stays the same, so any save of
// the login row writes the current session. It must be called with sessionLock held.
func (gc *GMClient) commitReplacement(ctx context.Context, next *GMClient, session *libgm.AuthData, qr bool, phoneID, remoteName string) error {
	ul := gc.UserLogin
	// Stop the old session first, so nothing it still does (handling events, saving, reactivating) reaches
	// the login after the swap.
	gc.eventLock.Lock()
	gc.replaced.Store(true)
	gc.eventLock.Unlock()
	gc.disconnect()

	lock := gc.Main.loginLock(ul.ID)
	lock.Lock()
	defer lock.Unlock()
	// The re-login may have been cancelled while the old session's events drained.
	if err := ctx.Err(); err != nil {
		gc.replaced.Store(false)
		return err
	}
	previous := gc.Meta.swapSession(ul.ID, session, qr, phoneID)
	oldName := ul.RemoteName
	if remoteName != "" {
		ul.RemoteName = remoteName
	}
	dbCtx := ul.Log.WithContext(gc.Main.br.BackgroundCtx)
	res, err := ul.Bridge.DB.UserLogin.GetDB().Exec(dbCtx, updateLoginSessionQuery,
		ul.BridgeID, ul.UserMXID, ul.ID, ul.RemoteName, dbutil.JSON{Data: gc.Meta})
	var rows int64
	if err == nil {
		rows, err = res.RowsAffected()
	}
	if err != nil || rows != 1 {
		gc.Meta.restoreSession(previous)
		ul.RemoteName = oldName
		gc.replaced.Store(false)
		if err != nil {
			return fmt.Errorf("failed to save replacement login session: %w", err)
		}
		return fmt.Errorf("%w: the login was deleted during the re-login", bridgev2.ErrLoginChangedConcurrently)
	}
	next.NewClient()
	ul.Client = next
	gc.successor = next
	return nil
}

// connectAfterReplace connects the client that replaced another one, unless bridgev2 disconnected it since
// (which it does before deleting the login).
func (gc *GMClient) connectAfterReplace(ctx context.Context) bool {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	if gc.stopped || gc.replaced.Load() {
		return false
	}
	gc.connectLocked(ctx)
	return true
}
