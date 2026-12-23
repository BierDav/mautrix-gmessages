// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2026 Tulir Asokan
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

package phoneagent

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"unicode"
)

// NormalizeE164 turns a phone number into E.164 (+4366…) with the contract's rules (GmNumbers.e164
// on the phone):
//
//  1. A number with anything but digits, whitespace and + - ( ) . / can't be normalized
//     (alphanumeric senders).
//  2. + or 00 followed by 8 to 15 digits, not starting with 0: + and the digits. Any other number
//     starting with + or 00 can't be normalized.
//  3. 6 digits or fewer: a short code, can't be normalized.
//  4. A national number with a trunk 0: the 0 replaced by defaultCountryCode (digits, no +), if
//     that is set. The phone tries libphonenumber first, which the bridge doesn't have, so other
//     national numbers (without a trunk 0) can't be normalized here.
func NormalizeE164(number, defaultCountryCode string) (string, bool) {
	var b strings.Builder
	for _, r := range number {
		switch {
		case r >= '0' && r <= '9', r == '+':
			b.WriteRune(r)
		case r == '-' || r == '.' || r == '/' || r == '(' || r == ')' || unicode.IsSpace(r):
			// formatting
		default:
			return "", false
		}
	}
	cleaned := b.String()
	if strings.HasPrefix(cleaned, "+") || strings.HasPrefix(cleaned, "00") {
		digits := strings.TrimPrefix(cleaned, "+")
		if len(digits) == len(cleaned) {
			digits = cleaned[2:]
		}
		if len(digits) < 8 || len(digits) > 15 || digits[0] == '0' || !isDigits(digits) {
			return "", false
		}
		return "+" + digits, true
	}
	if !isDigits(cleaned) || len(cleaned) <= 6 {
		return "", false
	}
	if cleaned[0] != '0' || !isDigits(defaultCountryCode) {
		return "", false
	}
	digits := defaultCountryCode + cleaned[1:]
	if len(digits) > 15 || digits[0] == '0' {
		return "", false
	}
	return "+" + digits, true
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// CanonicalNumber returns what HashNumber hashes: the number in E.164 if it can be normalized,
// else the number as given, lower-cased, without whitespace (so "BANK-ALERT" is "bank-alert" and
// "Spusu Info" is "spusuinfo").
func CanonicalNumber(number, defaultCountryCode string) string {
	if e164, ok := NormalizeE164(number, defaultCountryCode); ok {
		return e164
	}
	return strings.ToLower(strings.Join(strings.FieldsFunc(number, unicode.IsSpace), ""))
}

// HashNumber is h(number) from the contract: the first 16 hex digits of SHA-256 over the
// canonical number.
func HashNumber(number, defaultCountryCode string) string {
	sum := sha256.Sum256([]byte(CanonicalNumber(number, defaultCountryCode)))
	return hex.EncodeToString(sum[:])[:16]
}
