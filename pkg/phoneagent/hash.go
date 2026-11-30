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

// NormalizeE164 turns a phone number into E.164 (+4366…). It accepts numbers with a leading +
// or 00, and national numbers with a single leading 0 when defaultCountryCode (digits, no +) is
// set. Spaces, dashes, dots, slashes and parentheses are ignored. Anything else (short codes,
// alphanumeric senders, emails, bare digits without a prefix) can't be normalized and returns false.
func NormalizeE164(number, defaultCountryCode string) (string, bool) {
	var b strings.Builder
	for _, r := range strings.TrimSpace(number) {
		switch {
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		case r == '+' && b.Len() == 0:
			b.WriteRune(r)
		case r == '-' || r == '.' || r == '/' || r == '(' || r == ')' || unicode.IsSpace(r):
			// formatting
		default:
			return "", false
		}
	}
	cleaned := b.String()
	var digits string
	switch {
	case strings.HasPrefix(cleaned, "+"):
		digits = cleaned[1:]
	case strings.HasPrefix(cleaned, "00"):
		digits = cleaned[2:]
	case strings.HasPrefix(cleaned, "0") && defaultCountryCode != "" && isDigits(defaultCountryCode):
		digits = defaultCountryCode + cleaned[1:]
	default:
		return "", false
	}
	// E.164 numbers have at most 15 digits, and no country code starts with 0. Real numbers have
	// at least 7 digits including the country code; shorter ones are short codes.
	if len(digits) < 7 || len(digits) > 15 || digits[0] == '0' || !isDigits(digits) {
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
// else the number as given, lower-cased, without whitespace.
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
