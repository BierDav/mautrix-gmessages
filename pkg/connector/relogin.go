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
	"errors"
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
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

// Re-login replaces the session of an existing login in place, so the login keeps its ID and portal ID
// prefix and the rooms stay the same. QR and Google account pairing report unrelated phone IDs, so a login
// remembers the ID of each method it was paired with (UserLoginMetadata.QRPhoneID and GooglePhoneID). The
// first re-login with the other method has no ID to compare with: the bridge then compares the phone
// numbers of the SIMs the new pairing reports with the ones it knows, and asks the user to confirm if it
// can't tell.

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
	ErrReloginCancelled = bridgev2.RespError{
		Err:        "Re-login cancelled. The new pairing was removed and the login is unchanged.",
		ErrCode:    "FI.MAU.GMESSAGES.RELOGIN_CANCELLED",
		StatusCode: http.StatusBadRequest,
	}
)

const (
	LoginStepIDConfirmPhone = "fi.mau.gmessages.confirm_phone"
	confirmPhoneFieldID     = "confirm"
	confirmPhoneValue       = "confirm"
	cancelPhoneValue        = "cancel"
)

// phoneSIMProbeTimeout is how long a re-login waits for the newly paired phone to report its SIMs.
var phoneSIMProbeTimeout = 45 * time.Second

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

// pendingRelogin is a pairing that will replace the session of previous.
type pendingRelogin struct {
	previous   *GMClient
	session    *libgm.AuthData
	qr         bool
	phoneID    string
	remoteName string
}

// unpair removes the pairing from the phone, for a re-login that won't use it.
func (pr *pendingRelogin) unpair(gc *GMConnector, log zerolog.Logger) {
	if pr == nil || pr.session == nil {
		return
	} else if hooks := gc.testHooks; hooks != nil {
		hooks.unpair(pr.session)
		return
	}
	cli := libgm.NewClient(pr.session, nil, log.With().Str("component", "relogin unpair").Logger(), gc.br.GetHTTPClientSettings())
	ctx, cancel := context.WithTimeout(log.WithContext(gc.br.BackgroundCtx), 30*time.Second)
	defer cancel()
	if err := cli.Unpair(ctx); err != nil {
		log.Warn().Err(err).Msg("Failed to remove the unused pairing from the phone")
	}
	cli.Disconnect()
}

type phoneIdentity int

const (
	phoneUnknown phoneIdentity = iota
	phoneMatches
	phoneDiffers
)

// simPhoneNumbers returns the digits of the phone numbers the SIMs report, in both the international and
// the formatted form (which may be national), so that sessions that report different forms still match.
func simPhoneNumbers(sims []*gmproto.SIMCard) map[string]struct{} {
	numbers := make(map[string]struct{})
	for _, sim := range sims {
		for _, number := range []string{sim.GetSIMData().GetInternationalPhoneNumber(), sim.GetSIMData().GetFormattedPhoneNumber()} {
			var digits strings.Builder
			for _, r := range number {
				if r >= '0' && r <= '9' {
					digits.WriteRune(r)
				}
			}
			// Short codes aren't an identity.
			if digits.Len() >= 6 {
				numbers[digits.String()] = struct{}{}
			}
		}
	}
	return numbers
}

// comparePhoneSIMs says whether the SIMs a new pairing reports belong to the phone the login knows. One
// shared phone number is enough (a SIM may have been replaced); no shared number while both sides report
// numbers means another phone.
func comparePhoneSIMs(known, fresh []*gmproto.SIMCard) phoneIdentity {
	knownNumbers, freshNumbers := simPhoneNumbers(known), simPhoneNumbers(fresh)
	if len(knownNumbers) == 0 || len(freshNumbers) == 0 {
		return phoneUnknown
	}
	for number := range freshNumbers {
		if _, ok := knownNumbers[number]; ok {
			return phoneMatches
		}
	}
	return phoneDiffers
}

// probePhoneSIMs connects the new pairing briefly and returns the SIMs the phone reports in its settings,
// or nil if it doesn't report any in time.
func (gc *GMConnector) probePhoneSIMs(ctx context.Context, session *libgm.AuthData, pushKeys *libgm.PushKeys) ([]*gmproto.SIMCard, error) {
	if hooks := gc.testHooks; hooks != nil {
		return hooks.probeSIMs(ctx, session)
	}
	log := zerolog.Ctx(ctx).With().Str("component", "phone identity check").Logger()
	probeCtx, cancel := context.WithTimeout(log.WithContext(gc.br.BackgroundCtx), phoneSIMProbeTimeout)
	defer cancel()
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	cli := libgm.NewClient(session, pushKeys, log, gc.br.GetHTTPClientSettings())
	sims := make(chan []*gmproto.SIMCard, 1)
	cli.SetEventHandler(func(evt any) {
		if settings, ok := evt.(*gmproto.Settings); ok && len(settings.GetSIMCards()) > 0 {
			select {
			case sims <- settings.GetSIMCards():
			default:
			}
		}
	})
	defer cli.Disconnect()
	if err := cli.Connect(probeCtx); err != nil {
		return nil, err
	}
	select {
	case result := <-sims:
		return result, nil
	case <-probeCtx.Done():
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		log.Warn().Msg("Phone didn't report its SIMs in time")
		return nil, nil
	}
}

// verifyNewPhone checks that the pairing in pr belongs to the phone of the login it replaces, for a pairing
// method the login has no phone ID for yet.
func (gc *GMConnector) verifyNewPhone(ctx context.Context, pr *pendingRelogin) (phoneIdentity, error) {
	known := pr.previous.Meta.GetSIMs()
	if len(known) == 0 {
		return phoneUnknown, nil
	}
	fresh, err := gc.probePhoneSIMs(ctx, pr.session, pr.previous.Meta.PublicPushKeys())
	log := zerolog.Ctx(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return phoneUnknown, err
		}
		log.Warn().Err(err).Msg("Failed to read the SIMs of the new pairing")
		return phoneUnknown, nil
	}
	result := comparePhoneSIMs(known, fresh)
	log.Info().
		Int("known_sims", len(known)).
		Int("reported_sims", len(fresh)).
		Int("result", int(result)).
		Msg("Compared the SIMs of the new pairing with the login's")
	return result, nil
}

// finishRelogin replaces the session of the login in pr with the new pairing, after checking that it's the
// same phone. If the bridge can't tell, it returns a step that asks the user to confirm.
func (gc *GMConnector) finishRelogin(ctx context.Context, pr *pendingRelogin) (*bridgev2.LoginStep, error) {
	ul := pr.previous.UserLogin
	verified := false
	if pr.previous.Meta.knownPhoneID(ul.ID, pr.qr) == "" {
		identity, err := gc.verifyNewPhone(ctx, pr)
		if err != nil {
			return nil, err
		}
		switch identity {
		case phoneDiffers:
			go pr.unpair(gc, ul.Log)
			return nil, ErrPairDifferentPhone
		case phoneUnknown:
			return confirmPhoneStep(ul), nil
		}
		verified = true
	}
	return gc.applyRelogin(ctx, pr, verified)
}

func (gc *GMConnector) applyRelogin(ctx context.Context, pr *pendingRelogin, verified bool) (*bridgev2.LoginStep, error) {
	ul, err := pr.previous.replaceLoginSession(ctx, pr.session, pr.qr, pr.phoneID, pr.remoteName, verified)
	if err != nil {
		if errors.Is(err, ErrPairDifferentPhone) {
			go pr.unpair(gc, pr.previous.UserLogin.Log)
		}
		return nil, err
	}
	return completeLoginStep(ul, true), nil
}

func confirmPhoneStep(ul *bridgev2.UserLogin) *bridgev2.LoginStep {
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       LoginStepIDConfirmPhone,
		Instructions: msgStepConfirmPhoneInstructions.Render(map[string]any{"login_id": string(ul.ID)}),
		UserInputParams: &bridgev2.LoginUserInputParams{
			Fields: []bridgev2.LoginInputDataField{{
				Type:        bridgev2.LoginInputFieldTypeSelect,
				ID:          confirmPhoneFieldID,
				Name:        msgFieldConfirmPhoneName.Message(),
				Description: msgFieldConfirmPhoneDescription.Message(),
				Options: []bridgev2.LoginInputOption{
					{Value: confirmPhoneValue, Label: msgOptionConfirmPhone.Message()},
					{Value: cancelPhoneValue, Label: msgOptionCancelPhone.Message()},
				},
			}},
		},
	}
}

// submitPhoneConfirmation finishes a re-login that waited for the user to confirm the phone.
func (gc *GMConnector) submitPhoneConfirmation(ctx context.Context, pr *pendingRelogin, input map[string]string) (*bridgev2.LoginStep, error) {
	if pr == nil {
		return nil, errors.New("no re-login is waiting for confirmation")
	}
	if strings.TrimSpace(strings.ToLower(input[confirmPhoneFieldID])) != confirmPhoneValue {
		go pr.unpair(gc, pr.previous.UserLogin.Log)
		return nil, ErrReloginCancelled
	}
	return gc.applyRelogin(ctx, pr, true)
}

// existingLoginForPhone finds the login of user that phoneID already belongs to under another login ID,
// such as a Google account login that later paired with QR. It fails if the phone belongs to a login of
// another user. A login with the phone ID as its own ID is left to NewLogin.
func (gc *GMConnector) existingLoginForPhone(ctx context.Context, user *bridgev2.User, qr bool, phoneID string) (*GMClient, error) {
	match, err := gc.loginIDForPhone(ctx, user, qr, phoneID)
	if err != nil || match == "" {
		return nil, err
	}
	ul, err := gc.br.GetExistingUserLoginByID(ctx, match)
	if err != nil {
		return nil, fmt.Errorf("failed to load login %s: %w", match, err)
	} else if ul == nil {
		return nil, bridgev2.ErrLoginChangedConcurrently
	}
	return getReloginClient(user, ul)
}

// loginIDForPhone returns the ID of the login of user that phoneID belongs to under another ID, if any.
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
			sameID := string(login.ID) == phoneID
			alias := meta != nil && !sameID && samePhoneID(meta.knownPhoneID(login.ID, qr), phoneID, qr)
			if !sameID && !alias {
				continue
			} else if login.UserMXID != user.MXID {
				return "", ErrPhoneOfAnotherUser
			} else if alias {
				match = login.ID
			}
		}
	}
	return match, nil
}

const updateLoginSessionQuery = `
	UPDATE user_login SET remote_name=$4, metadata=$5
	WHERE bridge_id=$1 AND user_mxid=$2 AND id=$3
`

// replaceLoginSession swaps in a new session for this login in place, keeping its ID and portal prefix, and
// connects it. identityVerified says that the caller checked that the pairing belongs to the login's phone
// when there's no phone ID for this pairing method to compare with.
//
// It fails without changing anything if the login was deleted or is being deleted (bridgev2 disconnects
// the client before deleting it), or if the database row is gone.
func (gc *GMClient) replaceLoginSession(ctx context.Context, session *libgm.AuthData, qr bool, phoneID, remoteName string, identityVerified bool) (*bridgev2.UserLogin, error) {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	ul := gc.UserLogin
	if gc.replaced.Load() || gc.stopped || ul.Client != gc {
		return nil, bridgev2.ErrLoginChangedConcurrently
	}
	known := gc.Meta.knownPhoneID(ul.ID, qr)
	if phoneID != "" && known != "" && !samePhoneID(known, phoneID, qr) {
		return nil, ErrPairDifferentPhone
	} else if known == "" && !identityVerified {
		return nil, ErrPhoneNotVerified
	}
	replacement := gc.Meta.withSession(ul.ID, session, qr, phoneID)
	next, err := gc.Main.newGMClient(ctx, ul, replacement)
	if err != nil {
		return nil, err
	} else if err = ctx.Err(); err != nil {
		return nil, err
	}
	wasLoggedIn := gc.IsLoggedIn()
	if err = gc.commitReplacement(next, remoteName); err != nil {
		if wasLoggedIn {
			go gc.reconnect(ul.Log.WithContext(gc.Main.br.BackgroundCtx))
		}
		return nil, err
	}
	if !next.connectAfterReplace(ul.Log.WithContext(gc.Main.br.BackgroundCtx)) {
		return nil, fmt.Errorf("%w: the login was removed during the re-login", bridgev2.ErrLoginChangedConcurrently)
	}
	return ul, nil
}

// commitReplacement stops this client and makes next the client of the login, in memory and in the
// database. It must be called with sessionLock held.
func (gc *GMClient) commitReplacement(next *GMClient, remoteName string) error {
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
	oldMeta, oldName := ul.Metadata, ul.RemoteName
	ul.Metadata = next.Meta
	if remoteName != "" {
		ul.RemoteName = remoteName
	}
	ctx := ul.Log.WithContext(gc.Main.br.BackgroundCtx)
	res, err := ul.Bridge.DB.UserLogin.GetDB().Exec(ctx, updateLoginSessionQuery,
		ul.BridgeID, ul.UserMXID, ul.ID, ul.RemoteName, dbutil.JSON{Data: next.Meta})
	var rows int64
	if err == nil {
		rows, err = res.RowsAffected()
	}
	if err != nil || rows != 1 {
		ul.Metadata, ul.RemoteName = oldMeta, oldName
		gc.replaced.Store(false)
		if err != nil {
			return fmt.Errorf("failed to save replacement login session: %w", err)
		}
		return fmt.Errorf("%w: the login was deleted during the re-login", bridgev2.ErrLoginChangedConcurrently)
	}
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
