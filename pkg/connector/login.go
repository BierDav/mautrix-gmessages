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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

const (
	LoginFlowIDGoogle = "google"
	LoginFlowIDQR     = "qr"
)

const (
	LoginStepIDQR       = "fi.mau.gmessages.qr"
	LoginStepIDGoogle   = "fi.mau.gmessages.google_account"
	LoginStepIDEmoji    = "fi.mau.gmessages.emoji"
	LoginStepIDComplete = "fi.mau.gmessages.complete"
)

const (
	pairingErrMsgNoDevices          = "No devices found. Make sure you've enabled account pairing in the Google Messages app on your phone."
	pairingErrPhoneNotResponding    = "Phone not responding. Make sure your phone is connected to the internet and that account pairing is enabled in the Google Messages app. You may need to keep the app open and/or disable battery optimizations."
	pairingErrMsgPhoneInactive      = "Google Messages on your phone hasn't connected to this Google account recently. Open Google Messages on your phone, tap your profile picture, then Device pairing, and make sure it's signed in with the same Google account. Then try again."
	pairingErrMsgPhoneNotFound      = "Your phone isn't ready for pairing. Open Google Messages on your phone, then try again. If you switched to a different phone, remove this account and add it again."
	pairingErrMsgIncorrectEmoji     = "Incorrect emoji chosen on phone, please try again"
	pairingErrMsgCallerNoPermission = "That Google Account doesn't seem to have permission to use Google Messages for Web"
	pairingErrMsgCancelled          = "Pairing cancelled on phone"
	pairingErrMsgTimeout            = "Pairing timed out, please try again"
	pairingErrMsgQRTimeout          = "Scanning QR code timed out, please try again"
	pairingErrMsgStartUnknown       = "Failed to start login"
	pairingErrMsgWaitUnknown        = "Failed to finish login"
	pairingErrMsgQRRefreshUnknown   = "Failed to refresh QR code"
)

var (
	ErrPairNoDevices          = bridgev2.RespError{Err: pairingErrMsgNoDevices, ErrCode: "FI.MAU.GMESSAGES.PAIR_NO_DEVICES", StatusCode: http.StatusBadRequest}
	ErrPairPhoneNotResponding = bridgev2.RespError{Err: pairingErrPhoneNotResponding, ErrCode: "FI.MAU.GMESSAGES.PAIR_INIT_TIMEOUT", StatusCode: http.StatusBadRequest}
	ErrPairPhoneNotFound      = bridgev2.RespError{Err: pairingErrMsgPhoneNotFound, ErrCode: "FI.MAU.GMESSAGES.PAIR_PHONE_NOT_FOUND", StatusCode: http.StatusBadRequest}
	ErrPairPhoneInactive      = bridgev2.RespError{Err: pairingErrMsgPhoneInactive, ErrCode: "FI.MAU.GMESSAGES.PAIR_PHONE_INACTIVE", StatusCode: http.StatusBadRequest}
	ErrPairIncorrectEmoji     = bridgev2.RespError{Err: pairingErrMsgIncorrectEmoji, ErrCode: "FI.MAU.GMESSAGES.PAIR_INCORRECT_EMOJI", StatusCode: http.StatusBadRequest}
	ErrPairCancelled          = bridgev2.ErrLoginCancelled.WithMessage(pairingErrMsgCancelled)
	ErrPairTimeout            = bridgev2.ErrLoginTimedOut.WithMessage(pairingErrMsgTimeout)
	ErrPairQRTimeout          = bridgev2.ErrLoginTimedOut.WithMessage(pairingErrMsgQRTimeout)
	ErrPairCallerNoPermission = bridgev2.RespError{Err: pairingErrMsgCallerNoPermission, ErrCode: "FI.MAU.GMESSAGES.ACCOUNT_CANT_PAIR", StatusCode: http.StatusBadRequest}
	ErrPairStartUnknown       = bridgev2.RespError(mautrix.MUnknown.WithMessage(pairingErrMsgStartUnknown))
	ErrPairWaitUnknown        = bridgev2.RespError(mautrix.MUnknown.WithMessage(pairingErrMsgWaitUnknown))
	ErrPairQRRefreshUnknown   = bridgev2.RespError(mautrix.MUnknown.WithMessage(pairingErrMsgQRRefreshUnknown))
	ErrPairDifferentPhone     = bridgev2.RespError{Err: "This is a different Google Messages phone or account. Pair the phone used for this login.", ErrCode: "FI.MAU.GMESSAGES.PAIR_DIFFERENT_PHONE", StatusCode: http.StatusBadRequest}
)

var LoginFlows = []bridgev2.LoginFlow{{
	Name:        msgFlowGoogleName.Message(),
	Description: msgFlowGoogleDescription.Message(),
	ID:          LoginFlowIDGoogle,
}, {
	Name:        msgFlowQRName.Message(),
	Description: msgFlowQRDescription.Message(),
	ID:          LoginFlowIDQR,
}}

func (gc *GMConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return LoginFlows
}

func (gc *GMConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	switch flowID {
	case LoginFlowIDGoogle:
		return &GoogleLoginProcess{Main: gc, User: user}, nil
	case LoginFlowIDQR:
		return &QRLoginProcess{Main: gc, User: user, MaxAttempts: 6}, nil
	default:
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
}

type QRLoginProcess struct {
	Main        *GMConnector
	User        *bridgev2.User
	Client      *libgm.Client
	PairSuccess chan *gmproto.PairedData
	PrevStart   time.Time
	MaxAttempts int

	previous *GMClient
	// switchConfirmed is set once the user confirmed a re-login that switches the pairing method.
	switchConfirmed bool
	bgCancel        context.CancelFunc
}

var (
	_ bridgev2.LoginProcessDisplayAndWait = (*QRLoginProcess)(nil)
	_ bridgev2.LoginProcessWithOverride   = (*QRLoginProcess)(nil)
	_ bridgev2.LoginProcessUserInput      = (*QRLoginProcess)(nil)
)

// SubmitUserInput takes the confirmation of a re-login that switches to QR pairing.
func (ql *QRLoginProcess) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	if ql.previous == nil || ql.switchConfirmed {
		return nil, errors.New("no confirmation was asked for")
	} else if err := checkSwitchConfirmation(input); err != nil {
		return nil, err
	}
	ql.switchConfirmed = true
	return ql.Start(ctx)
}

func (ql *QRLoginProcess) StartWithOverride(ctx context.Context, override *bridgev2.UserLogin) (*bridgev2.LoginStep, error) {
	var err error
	ql.previous, err = getReloginClient(ql.User, override)
	if err != nil {
		return nil, err
	} else if ql.previous.needsSwitchConfirmation(true) {
		return confirmSwitchStep(override, true), nil
	}
	return ql.Start(ctx)
}

func (ql *QRLoginProcess) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	ql.PairSuccess = make(chan *gmproto.PairedData, 1)
	ql.Client = libgm.NewClient(
		libgm.NewAuthData(),
		nil,
		ql.User.Log.With().Str("component", "libgm").Str("parent_action", "qr pair").Logger(),
		ql.Main.br.GetHTTPClientSettings(),
	)
	ql.Client.SetEventHandler(func(evt any) {
		ql.Client.Logger.Warn().Type("event_type", evt).Msg("Unexpected pre-pairing event")
	})
	callback := func(data *gmproto.PairedData) {
		select {
		case ql.PairSuccess <- data:
		default:
		}
	}
	ql.Client.PairCallback.Store(&callback)
	err := ql.Client.FetchConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrPairStartUnknown, err)
	}
	bgCtx, bgCancel := context.WithCancel(ql.Client.Logger.WithContext(ql.Main.br.BackgroundCtx))
	ql.bgCancel = bgCancel
	qr, err := ql.Client.StartLogin(bgCtx)
	if err != nil {
		ql.Cancel()
		return nil, fmt.Errorf("%w: %w", ErrPairStartUnknown, err)
	}
	ql.PrevStart = time.Now()
	return ql.qrStep(qr), nil
}

func (ql *QRLoginProcess) qrStep(qr string) *bridgev2.LoginStep {
	instructions := msgStepQRInstructions
	if ql.previous != nil {
		instructions = msgStepQRReloginInstructions
	}
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeDisplayAndWait,
		StepID:       LoginStepIDQR,
		Instructions: instructions.Message(),
		DisplayAndWaitParams: &bridgev2.LoginDisplayAndWaitParams{
			Type: bridgev2.LoginDisplayTypeQR,
			Data: qr,
		},
	}
}

func (ql *QRLoginProcess) Cancel() {
	if ql.Client != nil {
		ql.Client.Disconnect()
	}
	if c := ql.bgCancel; c != nil {
		c()
	}
}

const QRExpiryTime = 30 * time.Second

func (ql *QRLoginProcess) Wait(ctx context.Context) (*bridgev2.LoginStep, error) {
	after := time.NewTimer(time.Until(ql.PrevStart.Add(QRExpiryTime)))
	defer after.Stop()
	select {
	case data := <-ql.PairSuccess:
		defer func() {
			if c := ql.bgCancel; c != nil {
				c()
			}
		}()
		return ql.Main.finishLogin(ctx, ql.User, ql.Client, ql.previous, ql.switchConfirmed, true, data.GetMobile().GetSourceID(), "")
	case <-after.C:
		ql.MaxAttempts--
		if ql.MaxAttempts <= 0 {
			ql.Cancel()
			return nil, ErrPairQRTimeout
		}
		newQR, err := ql.Client.RefreshPhoneRelay()
		if err != nil {
			ql.Cancel()
			return nil, fmt.Errorf("%w: %w", ErrPairQRRefreshUnknown, err)
		}
		ql.PrevStart = time.Now()
		return ql.qrStep(newQR), nil
	case <-ctx.Done():
		ql.Cancel()
		return nil, ctx.Err()
	}
}

type GoogleLoginProcess struct {
	Main   *GMConnector
	User   *bridgev2.User
	Client *libgm.Client
	Sess   *libgm.PairingSession

	previous *GMClient
	// switchConfirmed is set once the user confirmed a re-login that switches the pairing method.
	switchConfirmed bool
	bgCancel        context.CancelFunc
}

var (
	_ bridgev2.LoginProcessUserInput      = (*GoogleLoginProcess)(nil)
	_ bridgev2.LoginProcessDisplayAndWait = (*GoogleLoginProcess)(nil)
	_ bridgev2.LoginProcessCookies        = (*GoogleLoginProcess)(nil)
	_ bridgev2.LoginProcessWithOverride   = (*GoogleLoginProcess)(nil)
)

var loginStepCookies *bridgev2.LoginStep

func init() {
	cookies := map[string]string{
		"OSID":             "messages.google.com",
		"SID":              ".google.com",
		"HSID":             ".google.com",
		"SSID":             ".google.com",
		"APISID":           ".google.com",
		"SAPISID":          ".google.com",
		"__Secure-1PSIDTS": ".google.com",
	}
	requiredCookies := []string{"SID", "HSID", "OSID", "SSID", "APISID", "SAPISID"}
	cookieFields := make([]bridgev2.LoginCookieField, len(cookies))
	i := 0
	for cookie, domain := range cookies {
		cookieFields[i] = bridgev2.LoginCookieField{
			ID:       cookie,
			Required: slices.Contains(requiredCookies, cookie),
			Sources: []bridgev2.LoginCookieFieldSource{{
				Type:         bridgev2.LoginCookieTypeCookie,
				Name:         cookie,
				CookieDomain: domain,
			}},
		}
		i++
	}
	loginStepCookies = &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeCookies,
		StepID:       LoginStepIDGoogle,
		Instructions: msgStepCookiesInstructions.Message(),
		CookiesParams: &bridgev2.LoginCookiesParams{
			URL:    "https://accounts.google.com/AccountChooser?continue=https://messages.google.com/web/config",
			Fields: cookieFields,
		},
	}
}

func (gl *GoogleLoginProcess) Cancel() {
	if gl.Client != nil {
		gl.Client.Disconnect()
	}
	if c := gl.bgCancel; c != nil {
		c()
	}
}

// SubmitUserInput takes the confirmation of a re-login that switches to Google account pairing.
func (gl *GoogleLoginProcess) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	if gl.previous == nil || gl.switchConfirmed {
		return nil, errors.New("no confirmation was asked for")
	} else if err := checkSwitchConfirmation(input); err != nil {
		return nil, err
	}
	gl.switchConfirmed = true
	return gl.startRelogin(ctx)
}

func (gl *GoogleLoginProcess) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	return loginStepCookies, nil
}

func (gl *GoogleLoginProcess) StartWithOverride(ctx context.Context, override *bridgev2.UserLogin) (*bridgev2.LoginStep, error) {
	previous, err := getReloginClient(gl.User, override)
	if err != nil {
		return nil, err
	}
	gl.previous = previous
	if previous.needsSwitchConfirmation(false) {
		return confirmSwitchStep(override, false), nil
	}
	return gl.startRelogin(ctx)
}

func (gl *GoogleLoginProcess) startRelogin(ctx context.Context) (*bridgev2.LoginStep, error) {
	sess := gl.previous.sessionForRelogin()
	if sess != nil && sess.IsGoogleAccount() && !sess.HasPairing() && sess.HasCookies() {
		return gl.submitWithAuthData(ctx, sess.CopyForRepair(), true)
	}
	return loginStepCookies, nil
}

func (gl *GoogleLoginProcess) SubmitCookies(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	ad := libgm.NewAuthData()
	ad.SetCookies(cookies)
	if gl.previous != nil {
		if sess := gl.previous.sessionForRelogin(); sess != nil && sess.IsGoogleAccount() {
			if reuse := sess.CopyForReauth(cookies); reuse != nil {
				step, err := gl.reusePairing(ctx, reuse)
				if step != nil || err != nil {
					return step, err
				}
			}
			ad.DestPhoneID = sess.DestPhoneID
		}
	}
	return gl.submitWithAuthData(ctx, ad, false)
}

func (gl *GoogleLoginProcess) reusePairing(ctx context.Context, ad *libgm.AuthData) (*bridgev2.LoginStep, error) {
	client := libgm.NewClient(ad, gl.previous.Meta.PublicPushKeys(), gl.User.Log, gl.Main.br.GetHTTPClientSettings())
	defer client.Disconnect()
	if err := client.FetchConfig(ctx); err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Failed to fetch config with replacement cookies")
		return nil, nil
	} else if email := client.Config.GetDeviceInfo().GetEmail(); email == "" {
		return nil, nil
	} else if !strings.EqualFold(email, ad.Mobile.GetSourceID()) {
		return nil, ErrPairDifferentPhone
	}
	if err := client.RefreshAuthToken(ctx); err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Could not reuse existing pairing with replacement cookies")
		return nil, nil
	}
	// The same pairing as the login's session, so the same phone.
	ul, err := gl.previous.replaceLoginSession(ctx, ad, false, "", ad.Mobile.GetSourceID(), true)
	if err != nil {
		return nil, err
	}
	return completeLoginStep(ul, true), nil
}

func (gl *GoogleLoginProcess) submitWithAuthData(ctx context.Context, ad *libgm.AuthData, repair bool) (*bridgev2.LoginStep, error) {
	gl.Client = libgm.NewClient(
		ad,
		nil,
		gl.User.Log.With().Str("component", "libgm").Str("parent_action", "google pair").Logger(),
		gl.Main.br.GetHTTPClientSettings(),
	)
	gl.Client.SetEventHandler(func(evt any) {
		if _, ok := evt.(*events.CookiesUpdated); ok {
			// Saved with the login once pairing completes.
			return
		}
		gl.Client.Logger.Warn().Type("event_type", evt).Msg("Unexpected pre-pairing event")
	})
	err := gl.Client.FetchConfig(ctx)
	if err != nil {
		if repair {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to fetch config to re-pair with existing cookies")
			return loginStepCookies, nil
		}
		return nil, fmt.Errorf("%w: %w", ErrPairStartUnknown, err)
	} else if repair && gl.Client.Config.GetDeviceInfo().GetEmail() == "" {
		zerolog.Ctx(ctx).Debug().Msg("No email found in config, can't re-pair with existing cookies")
		return loginStepCookies, nil
	}
	if gl.previous != nil {
		knownID := gl.previous.Meta.knownPhoneID(gl.previous.UserLogin.ID, false)
		knownEmail, _, _ := strings.Cut(knownID, "/")
		if email := gl.Client.Config.GetDeviceInfo().GetEmail(); knownEmail != "" && email != "" && !strings.EqualFold(knownEmail, email) {
			return nil, ErrPairDifferentPhone
		}
	}
	var emoji string
	bgCtx, cancel := context.WithCancel(gl.Client.Logger.WithContext(gl.Main.br.BackgroundCtx))
	gl.bgCancel = cancel
	emoji, gl.Sess, err = gl.Client.StartGaiaPairing(ctx, bgCtx)
	if err != nil {
		gl.Cancel()
		var reqErr events.RequestError
		switch {
		case errors.Is(err, libgm.ErrNoDevicesFound):
			return nil, ErrPairNoDevices
		case errors.Is(err, libgm.ErrPhoneNotFound):
			return nil, ErrPairPhoneNotFound
		case errors.Is(err, libgm.ErrPhoneInactive):
			return nil, ErrPairPhoneInactive
		case errors.Is(err, libgm.ErrPairingInitTimeout):
			return nil, ErrPairPhoneNotResponding
		case errors.Is(err, events.ErrCallerNoPermission):
			return nil, ErrPairCallerNoPermission
		case errors.As(err, &reqErr) && reqErr.Data != nil:
			return nil, fmt.Errorf("%w (%w)", ErrPairStartUnknown.AppendMessage(": unexpected Google error %d", reqErr.Data.Type), err)
		default:
			return nil, fmt.Errorf("%w: %w", ErrPairStartUnknown, err)
		}
	}
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeDisplayAndWait,
		StepID:       LoginStepIDEmoji,
		Instructions: msgStepEmojiInstructions.Message(),
		DisplayAndWaitParams: &bridgev2.LoginDisplayAndWaitParams{
			Type:     bridgev2.LoginDisplayTypeEmoji,
			Data:     emoji,
			ImageURL: libgm.GetEmojiSVG(emoji),
		},
	}, nil
}

func (gl *GoogleLoginProcess) Wait(ctx context.Context) (*bridgev2.LoginStep, error) {
	defer func() {
		if c := gl.bgCancel; c != nil {
			c()
		}
	}()
	phoneID, err := gl.Client.FinishGaiaPairing(ctx, gl.Sess)
	if err != nil {
		gl.Client.Disconnect()
		var reqErr events.RequestError
		switch {
		case errors.Is(err, libgm.ErrIncorrectEmoji):
			return nil, ErrPairIncorrectEmoji
		case errors.Is(err, libgm.ErrPairingCancelled):
			return nil, ErrPairCancelled
		case errors.Is(err, libgm.ErrPairingTimeout):
			return nil, ErrPairTimeout
		case errors.Is(err, context.Canceled):
			// This should only happen if the client already disconnected, so clients will probably never see this error code.
			return nil, err
		case errors.As(err, &reqErr) && reqErr.Data != nil:
			return nil, fmt.Errorf("%w (%w)", ErrPairWaitUnknown.AppendMessage(": unexpected Google error %d", reqErr.Data.Type), err)
		default:
			return nil, fmt.Errorf("%w: %w", ErrPairWaitUnknown, err)
		}
	}
	return gl.Main.finishLogin(ctx, gl.User, gl.Client, gl.previous, gl.switchConfirmed, false, phoneID, gl.Client.AuthData.Mobile.GetSourceID())
}

// finishLogin stores a new pairing: in the login it re-authenticates (previous), in the login the phone
// already belongs to, or in a new login. switchConfirmed says that the user confirmed a re-login that
// switches the pairing method. If the pairing can't be stored, it's removed from the phone.
func (gc *GMConnector) finishLogin(ctx context.Context, user *bridgev2.User, client *libgm.Client, previous *GMClient, switchConfirmed, qr bool, phoneID, remoteName string) (step *bridgev2.LoginStep, err error) {
	client.Disconnect()
	staged := &stagedPairing{session: client.AuthData}
	defer func() {
		if err != nil {
			staged.revoke(gc, user.Log)
		}
	}()
	if phoneID == "" {
		return nil, fmt.Errorf("%w: pairing returned no phone ID", ErrPairWaitUnknown)
	}
	if qr {
		// Reconnecting before the phone saves the pair data can cause it to unpair the bridge.
		select {
		case <-time.After(qrPairSettleDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	// Check which login the phone belongs to and store it there in one go, so that two logins can't claim
	// the same phone.
	gc.phoneClaimLock.Lock()
	defer gc.phoneClaimLock.Unlock()
	target, err := gc.reloginTarget(ctx, user, previous, qr, phoneID)
	if err != nil {
		return nil, err
	} else if target != nil {
		// An explicit re-login confirmed a switch of pairing method for previous only.
		confirmed := switchConfirmed && target == previous
		ul, swapErr := target.replaceLoginSession(ctx, client.AuthData, qr, phoneID, remoteName, confirmed)
		if ul != nil {
			// Stored in the login, so it's no longer staged. If the login was removed before the new session
			// connected (swapErr), its deletion takes care of the pairing.
			staged.keep()
		}
		if swapErr != nil {
			return nil, swapErr
		}
		return completeLoginStep(ul, true), nil
	}
	ul, err := gc.newLogin(ctx, user, client.AuthData, qr, phoneID, remoteName)
	if err != nil {
		return nil, err
	}
	ul.Client.Connect(ul.Log.WithContext(gc.br.BackgroundCtx))
	return completeLoginStep(ul, false), nil
}

// qrPairSettleDelay is how long to wait after QR pairing before using the pairing. It's a variable so that
// tests can shorten it.
var qrPairSettleDelay = 2 * time.Second

func (gc *GMConnector) newLogin(ctx context.Context, user *bridgev2.User, session *libgm.AuthData, qr bool, phoneID, remoteName string) (*bridgev2.UserLogin, error) {
	loginID := networkid.UserLoginID(phoneID)
	var idPrefix string
	if gc.Config.DeterministicIDPrefix {
		idHash := sha256.Sum256([]byte(loginID))
		idPrefix = hex.EncodeToString(idHash[:8])
	} else {
		var err error
		idPrefix, err = gc.DB.GetLoginPrefix(ctx, loginID)
		if err != nil {
			return nil, fmt.Errorf("failed to get login prefix: %w", err)
		}
	}
	meta := &UserLoginMetadata{IDPrefix: idPrefix}
	meta.swapSession(loginID, session, qr, phoneID)
	return user.NewLogin(ctx, &database.UserLogin{
		ID:         loginID,
		RemoteName: remoteName,
		Metadata:   meta,
	}, newLoginParams())
}

func newLoginParams() *bridgev2.NewLoginParams {
	return &bridgev2.NewLoginParams{
		// reloginTarget already refused phones that belong to another user's login, and sent the phones of
		// existing logins to the in-place swap. Reusing an existing login here would copy the session into
		// the metadata its old client still holds.
		DeleteOnConflict:  false,
		DontReuseExisting: true,
	}
}

func completeLoginStep(ul *bridgev2.UserLogin, relogin bool) *bridgev2.LoginStep {
	instructions := msgStepCompleteInstructions
	if relogin {
		instructions = msgStepReauthInstructions
	}
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       LoginStepIDComplete,
		Instructions: instructions.Message(),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: ul.ID,
			UserLogin:   ul,
		},
	}
}

func getReloginClient(user *bridgev2.User, override *bridgev2.UserLogin) (*GMClient, error) {
	if override == nil || override.UserMXID != user.MXID {
		return nil, errors.New("you can only re-authenticate your own login")
	}
	client, ok := override.Client.(*GMClient)
	if !ok || client.replaced.Load() {
		return nil, bridgev2.ErrLoginChangedConcurrently
	}
	return client, nil
}

func (gc *GMClient) sessionForRelogin() *libgm.AuthData {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	return gc.Meta.Session
}

// knownPhoneID falls back to the original login ID for logins created before the bridge
// saved both pairing identities. Google IDs contain an account email and a phone timestamp.
func (m *UserLoginMetadata) knownPhoneID(originalID networkid.UserLoginID, qr bool) string {
	m.lock.RLock()
	defer m.lock.RUnlock()
	return m.knownPhoneIDUnlocked(originalID, qr)
}

func (m *UserLoginMetadata) knownPhoneIDUnlocked(originalID networkid.UserLoginID, qr bool) string {
	if qr && m.QRPhoneID != "" {
		return m.QRPhoneID
	} else if !qr && m.GooglePhoneID != "" {
		return m.GooglePhoneID
	}
	email, phone, _ := strings.Cut(string(originalID), "/")
	_, err := strconv.ParseUint(phone, 10, 64)
	originalQR := err != nil || !strings.Contains(email, "@")
	if qr == originalQR {
		return string(originalID)
	}
	return ""
}

// sessionFields are the fields of UserLoginMetadata that a re-login replaces.
type sessionFields struct {
	session       *libgm.AuthData
	qrPhoneID     string
	googlePhoneID string
}

// swapSession puts session into the metadata in place and records phoneID as the login's phone ID for the
// pairing method, keeping the phone ID of the other method. It returns the previous values for
// restoreSession.
func (m *UserLoginMetadata) swapSession(originalID networkid.UserLoginID, session *libgm.AuthData, qr bool, phoneID string) sessionFields {
	m.lock.Lock()
	defer m.lock.Unlock()
	previous := sessionFields{session: m.Session, qrPhoneID: m.QRPhoneID, googlePhoneID: m.GooglePhoneID}
	m.QRPhoneID = m.knownPhoneIDUnlocked(originalID, true)
	m.GooglePhoneID = m.knownPhoneIDUnlocked(originalID, false)
	if qr && phoneID != "" {
		m.QRPhoneID = phoneID
	} else if phoneID != "" {
		m.GooglePhoneID = phoneID
	}
	m.Session = session
	return previous
}

func (m *UserLoginMetadata) restoreSession(previous sessionFields) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.Session, m.QRPhoneID, m.GooglePhoneID = previous.session, previous.qrPhoneID, previous.googlePhoneID
}
