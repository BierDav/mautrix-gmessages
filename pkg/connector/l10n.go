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
	"go.mau.fi/util/l10n"
)

var L = l10n.NewNamespace("mautrix-gmessages")

var (
	msgFlowGoogleName            = L.Define("login.flow.google.name", "Google Account")
	msgFlowGoogleDescription     = L.Define("login.flow.google.description", "Log in with browser cookies for your Google account and pair by tapping an emoji on your phone. QR pairing is more stable because it does not depend on browser cookies. In Messages, tap your profile picture, then Device pairing, then QR code scanner.")
	msgFlowQRName                = L.Define("login.flow.qr.name", "QR Code")
	msgFlowQRDescription         = L.Define("login.flow.qr.description", "Pair by scanning a QR code on your phone")
	msgStepQRInstructions        = L.Define("login.step.qr.instructions", "Scan the QR code using the Google Messages app on your Android phone")
	msgStepQRReloginInstructions = L.Define("login.step.qr.relogin_instructions", "Scan the QR code on the same Android phone you used for this login. In Google Messages, tap your profile picture, then Device pairing, then QR code scanner.")
	msgStepCookiesInstructions   = L.Define("login.step.cookies.instructions", "Enter a JSON object with your cookies, or a cURL command copied from browser devtools.")
	msgStepEmojiInstructions     = L.Define("login.step.emoji.instructions", "Tap the emoji on the Google Messages app on your phone")
	msgStepReauthInstructions    = L.Define("login.step.reauth.instructions", "Successfully re-authenticated")
	msgStepCompleteInstructions  = L.Define("login.step.complete.instructions", "Successfully logged in")

	msgStepConfirmPhoneInstructions = L.Define("login.step.confirm_phone.instructions", "The phone paired, but the bridge couldn't check that it's the phone of login {login_id}: it couldn't compare the SIM phone numbers. Moving the login to another phone would show that phone's chats in this login's rooms.")
	msgFieldConfirmPhoneName        = L.Define("login.field.confirm_phone.name", "confirmation that this is the same phone")
	msgFieldConfirmPhoneDescription = L.Define("login.field.confirm_phone.description", "Enter `confirm` if you paired the same phone as before, or `cancel` to remove the new pairing and keep the login unchanged.")
	msgOptionConfirmPhone           = L.Define("login.field.confirm_phone.option.confirm", "it's the same phone")
	msgOptionCancelPhone            = L.Define("login.field.confirm_phone.option.cancel", "cancel the re-login")
)
