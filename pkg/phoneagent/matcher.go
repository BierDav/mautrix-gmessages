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
	"slices"
	"sync"
	"time"
)

const (
	// MissedAfter is how long an SMS may go without a matching message from Google Messages
	// before it counts as missed.
	MissedAfter = 2 * time.Minute
	// MatchTolerance is how far the provider's date and Google's timestamp of one message may differ.
	MatchTolerance = 2 * time.Minute
	// MaxSMSAge is the age above which SMS events (e.g. from catching up after a restart) are not
	// checked: the bridge backfills on reconnect anyway.
	MaxSMSAge = 30 * time.Minute
	// seenRetention is how long received messages are kept for matching SMS events that arrive late.
	seenRetention = MaxSMSAge + MatchTolerance
	maxSeen       = 4096
)

// Protocols of a received message.
const (
	ProtocolSMS = "sms"
	ProtocolMMS = "mms"
	ProtocolRCS = "rcs"
)

// SeenMessage is a message the bridge received from Google Messages.
type SeenMessage struct {
	ConversationID string
	MessageID      string
	Timestamp      time.Time
	Outgoing       bool
	// Protocol is ProtocolSMS, ProtocolMMS, ProtocolRCS or "" if unknown.
	Protocol string
	// ParticipantHashes are h(number) of the conversation's other participants.
	ParticipantHashes []string
}

// Matches says whether the SMS event describes the received message.
func Matches(evt *SMSEvent, msg *SeenMessage) bool {
	if (evt.Dir == DirOut) != msg.Outgoing {
		return false
	} else if msg.Protocol == ProtocolRCS {
		return false
	}
	diff := msg.Timestamp.Sub(evt.AtTime())
	if diff < -MatchTolerance || diff > MatchTolerance {
		return false
	}
	return AddrsMatch(evt.Addrs, msg.ParticipantHashes)
}

// AddrsMatch says whether an SMS event's addresses match a conversation's participant hashes: the
// sets must be equal, except that a one-address event matches any conversation containing that address
// (the provider may list a group MMS sender alone).
func AddrsMatch(addrs, participantHashes []string) bool {
	if len(addrs) == 0 || len(participantHashes) == 0 {
		return false
	}
	if len(addrs) == 1 {
		return slices.Contains(participantHashes, addrs[0])
	}
	for _, addr := range addrs {
		if !slices.Contains(participantHashes, addr) {
			return false
		}
	}
	for _, hash := range participantHashes {
		if !slices.Contains(addrs, hash) {
			return false
		}
	}
	return true
}

// ShouldCheck says whether an SMS event is checked for a missed message at all. Pending and
// failed messages are checked too: Google Messages has a message for every row it wrote (an
// outgoing SMS starts out pending, an MMS waiting for download is pending).
func ShouldCheck(evt *SMSEvent, now time.Time) bool {
	switch {
	case len(evt.Addrs) == 0:
		return false
	case evt.Dir != DirIn && evt.Dir != DirOut:
		return false
	case evt.Status != SMSStatusComplete && evt.Status != SMSStatusPending && evt.Status != SMSStatusFailed:
		return false
	}
	return now.Sub(evt.AtTime()) <= MaxSMSAge
}

type pendingSMS struct {
	evt        *SMSEvent
	receivedAt time.Time
}

// Matcher pairs SMS events from the phone with messages received from Google Messages, and reports
// the SMS events that stay unmatched for MissedAfter. It's safe for concurrent use.
type Matcher struct {
	lock     sync.Mutex
	seen     []*SeenMessage
	knownIDs map[string]time.Time
	pending  []pendingSMS
}

func NewMatcher() *Matcher {
	return &Matcher{}
}

// AddSeen records a message received from Google Messages and returns the pending SMS event it
// matches, if any. Status updates of a message already seen (same MessageID) are ignored.
func (m *Matcher) AddSeen(msg *SeenMessage, now time.Time) *SMSEvent {
	if now.Sub(msg.Timestamp) > seenRetention {
		// Too old to match any SMS event that is checked (e.g. from a backfill)
		return nil
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	if msg.MessageID != "" {
		if _, known := m.knownIDs[msg.MessageID]; known {
			return nil
		}
		if m.knownIDs == nil {
			m.knownIDs = make(map[string]time.Time)
		}
		m.knownIDs[msg.MessageID] = now
	}
	defer m.pruneSeen(now)
	for i, p := range m.pending {
		if Matches(p.evt, msg) {
			m.pending = slices.Delete(m.pending, i, i+1)
			return p.evt
		}
	}
	m.seen = append(m.seen, msg)
	return nil
}

func (m *Matcher) pruneSeen(now time.Time) {
	cut := 0
	for cut < len(m.seen) && (now.Sub(m.seen[cut].Timestamp) > seenRetention || len(m.seen)-cut > maxSeen) {
		cut++
	}
	if cut > 0 {
		m.seen = slices.Delete(m.seen, 0, cut)
	}
	for id, at := range m.knownIDs {
		if now.Sub(at) > seenRetention {
			delete(m.knownIDs, id)
		}
	}
}

// AddSMS records an SMS event. If it isn't checked (see ShouldCheck), it returns (false, nil). If it
// matches a message already received, it returns (false, that message). Otherwise it becomes
// pending and AddSMS returns (true, nil).
func (m *Matcher) AddSMS(evt *SMSEvent, now time.Time) (pending bool, matched *SeenMessage) {
	if !ShouldCheck(evt, now) {
		return false, nil
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	for i, msg := range m.seen {
		if Matches(evt, msg) {
			// One message matches one event
			m.seen = slices.Delete(m.seen, i, i+1)
			return false, msg
		}
	}
	m.pending = append(m.pending, pendingSMS{evt: evt, receivedAt: now})
	return true, nil
}

// TakeMissed removes and returns the SMS events that have been pending for MissedAfter.
func (m *Matcher) TakeMissed(now time.Time) []*SMSEvent {
	m.lock.Lock()
	defer m.lock.Unlock()
	var missed []*SMSEvent
	m.pending = slices.DeleteFunc(m.pending, func(p pendingSMS) bool {
		if now.Sub(p.receivedAt) >= MissedAfter {
			missed = append(missed, p.evt)
			return true
		}
		return false
	})
	return missed
}

// PendingCount returns how many SMS events wait for a matching message.
func (m *Matcher) PendingCount() int {
	m.lock.Lock()
	defer m.lock.Unlock()
	return len(m.pending)
}
