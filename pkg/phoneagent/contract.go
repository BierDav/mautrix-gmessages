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

// Package phoneagent implements the bridge side of the contract with an agent app on the phone
// (Prism), which reports the phone's SIMs, SMS/MMS metadata and the health of Google Messages over
// ntfy, and receives the bridge's state. See docs/sims-and-phone-agent.md.
package phoneagent

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Version is the contract version this package speaks. Messages with another version are ignored.
const Version = 1

const (
	TypeSIMs   = "sims"
	TypeSMS    = "sms"
	TypeHealth = "health"
	TypePong   = "pong"
	TypeState  = "state"
	TypePing   = "ping"
)

// Envelope is the part every message shares.
type Envelope struct {
	V     int    `json:"v"`
	Phone string `json:"phone"`
	Type  string `json:"type"`
	Time  int64  `json:"time"`
}

func (e Envelope) Timestamp() time.Time {
	return time.Unix(e.Time, 0)
}

// SIM is one subscription Android knows, active or not.
type SIM struct {
	Sub       int     `json:"sub"`
	Key       *string `json:"key"`
	Active    bool    `json:"active"`
	Slot      *int    `json:"slot"`
	Port      *int    `json:"port"`
	Number    *string `json:"number"`
	Carrier   string  `json:"carrier"`
	Name      string  `json:"name"`
	CarrierID *int    `json:"carrier_id"`
	Color     string  `json:"color"`
}

// GetNumber returns the SIM's own number, or "" if unknown.
func (s *SIM) GetNumber() string {
	if s == nil || s.Number == nil {
		return ""
	}
	return *s.Number
}

// Label is the name the owner sees for the SIM: the display name, else the carrier.
func (s *SIM) Label() string {
	if s == nil {
		return ""
	} else if s.Name != "" {
		return s.Name
	}
	return s.Carrier
}

// SIMsEvent lists the phone's subscriptions. The newest one is the current state.
type SIMsEvent struct {
	Envelope
	DefaultSMSSub *int  `json:"default_sms_sub"`
	SIMs          []SIM `json:"sims"`
}

// BySub returns the SIM with the given subscription ID, or nil.
func (e *SIMsEvent) BySub(sub int) *SIM {
	if e == nil {
		return nil
	}
	for i := range e.SIMs {
		if e.SIMs[i].Sub == sub {
			return &e.SIMs[i]
		}
	}
	return nil
}

// DefaultSMSSIM returns the SIM the phone sends SMS from by default, or nil if unknown.
func (e *SIMsEvent) DefaultSMSSIM() *SIM {
	if e == nil || e.DefaultSMSSub == nil {
		return nil
	}
	return e.BySub(*e.DefaultSMSSub)
}

const (
	DirIn  = "in"
	DirOut = "out"

	SMSStatusComplete = "complete"
	SMSStatusPending  = "pending"
	SMSStatusFailed   = "failed"
)

// SMSEvent is the metadata of one new SMS/MMS row in the phone's telephony provider.
type SMSEvent struct {
	Envelope
	Kind   string   `json:"kind"`
	Dir    string   `json:"dir"`
	Sub    int      `json:"sub"`
	Key    *string  `json:"key"`
	At     int64    `json:"at"`
	Addrs  []string `json:"addrs"`
	Status string   `json:"status"`
}

// AtTime is the provider's date of the message.
func (e *SMSEvent) AtTime() time.Time {
	return time.UnixMilli(e.At)
}

// MessagesHealth is the state of Google Messages on the phone. Fields that couldn't be read are nil.
type MessagesHealth struct {
	VersionCode        *int64  `json:"version_code"`
	SMSRole            *bool   `json:"sms_role"`
	DozeExempt         *bool   `json:"doze_exempt"`
	Bucket             *int    `json:"bucket"`
	RunAnyInBackground *string `json:"run_any_in_background"`
	Exempt             *bool   `json:"exempt"`
	Running            *bool   `json:"running"`
}

// HealthEvent reports whether the phone keeps Google Messages reachable.
type HealthEvent struct {
	Envelope
	Messages *MessagesHealth `json:"messages"`
	Shell    *bool           `json:"shell"`
	Network  *string         `json:"network"`
}

// MaxHealthyBucket is the highest app standby bucket that doesn't restrict Google Messages
// (10 active, 20 working set).
const MaxHealthyBucket = 20

// Warnings lists what in the health report can make the bridge lose the phone.
func (h *HealthEvent) Warnings() []string {
	if h == nil {
		return nil
	}
	var warnings []string
	m := h.Messages
	if m == nil {
		return []string{"Google Messages health is unknown"}
	}
	if m.DozeExempt != nil && !*m.DozeExempt {
		warnings = append(warnings, "Google Messages is not exempt from Doze")
	}
	if m.Bucket != nil && *m.Bucket > MaxHealthyBucket {
		warnings = append(warnings, fmt.Sprintf("Google Messages is in standby bucket %d (restricted above %d)", *m.Bucket, MaxHealthyBucket))
	}
	if m.SMSRole != nil && !*m.SMSRole {
		warnings = append(warnings, "Google Messages is not the default SMS app")
	}
	if m.RunAnyInBackground != nil && *m.RunAnyInBackground != "allow" {
		warnings = append(warnings, fmt.Sprintf("Google Messages may not run in the background (%s)", *m.RunAnyInBackground))
	}
	if m.Running != nil && !*m.Running {
		warnings = append(warnings, "Google Messages is not running")
	}
	if h.Shell != nil && !*h.Shell {
		warnings = append(warnings, "the phone agent's shell server is down")
	}
	return warnings
}

// PongEvent answers a ping.
type PongEvent struct {
	Envelope
	ID string `json:"id"`
}

// Bridge states the phone acts on.
const (
	StateConnected          = "connected"
	StatePhoneNotResponding = "phone-not-responding"
	StateUnpaired           = "unpaired"
	StateOtherBrowser       = "other-browser"
	StateError              = "error"
)

// StateEvent tells the phone the bridge's state.
type StateEvent struct {
	Envelope
	State  string `json:"state"`
	Detail string `json:"detail,omitempty"`
}

// PingEvent asks the phone for a pong and a fresh health report.
type PingEvent struct {
	Envelope
	ID string `json:"id"`
}

var (
	ErrWrongVersion = errors.New("unsupported contract version")
	ErrWrongPhone   = errors.New("message is for another phone")
	ErrUnknownType  = errors.New("unknown message type")
)

// Parse decodes a message from the phone. It returns *SIMsEvent, *SMSEvent, *HealthEvent or
// *PongEvent. Messages of another version, for another phone (if phone isn't empty) or of an
// unknown type return an error wrapping ErrWrongVersion, ErrWrongPhone or ErrUnknownType, which
// callers ignore. Unknown fields are ignored.
func Parse(data []byte, phone string) (any, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("failed to parse envelope: %w", err)
	}
	if env.V != Version {
		return nil, fmt.Errorf("%w %d", ErrWrongVersion, env.V)
	} else if phone != "" && env.Phone != phone {
		return nil, fmt.Errorf("%w %q", ErrWrongPhone, env.Phone)
	}
	var target any
	switch env.Type {
	case TypeSIMs:
		target = &SIMsEvent{}
	case TypeSMS:
		target = &SMSEvent{}
	case TypeHealth:
		target = &HealthEvent{}
	case TypePong:
		target = &PongEvent{}
	default:
		return nil, fmt.Errorf("%w %q", ErrUnknownType, env.Type)
	}
	if err := json.Unmarshal(data, target); err != nil {
		return nil, fmt.Errorf("failed to parse %s message: %w", env.Type, err)
	}
	return target, nil
}
