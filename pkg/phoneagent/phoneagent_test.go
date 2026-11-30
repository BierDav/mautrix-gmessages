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
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The examples from the contract (prism docs/gmessages-bridge.md).
const (
	exampleSIMs = `{"v":1,"phone":"david-pixel","type":"sims","time":1795000000,
 "default_sms_sub":1,
 "sims":[{"sub":1,"key":"3f2a","active":true,"slot":1,"port":0,
          "number":"+43660123","carrier":"spusu","name":"spusu","carrier_id":2600,
          "color":"#13aa00"},
         {"sub":7,"key":null,"active":false,"slot":null,"port":null,
          "number":null,"carrier":"A1","name":"","carrier_id":null,"color":"#ff0000","new_field":1}]}`
	exampleSMS = `{"v":1,"phone":"david-pixel","type":"sms","time":1795000000,
 "kind":"sms","dir":"in","sub":7,"key":"9c1e","at":1795000000123,
 "addrs":["a1b2c3d4e5f60718"],"status":"complete"}`
	exampleHealth = `{"v":1,"phone":"david-pixel","type":"health","time":1795000000,
 "messages":{"version_code":329729100,"sms_role":true,"doze_exempt":true,
             "bucket":10,"run_any_in_background":"allow","exempt":true,"running":true},
 "shell":true,"network":"wifi"}`
	examplePong = `{"v":1,"phone":"david-pixel","type":"pong","time":1795000001,"id":"abc"}`
)

func TestParseSIMs(t *testing.T) {
	parsed, err := Parse([]byte(exampleSIMs), "david-pixel")
	require.NoError(t, err)
	evt, ok := parsed.(*SIMsEvent)
	require.True(t, ok)
	assert.Equal(t, int64(1795000000), evt.Time)
	require.Len(t, evt.SIMs, 2)
	assert.Equal(t, "+43660123", evt.SIMs[0].GetNumber())
	assert.Equal(t, "spusu", evt.SIMs[0].Label())
	assert.Equal(t, 0, *evt.SIMs[0].Port)
	assert.False(t, evt.SIMs[1].Active)
	assert.Nil(t, evt.SIMs[1].Key)
	assert.Nil(t, evt.SIMs[1].Slot)
	assert.Equal(t, "", evt.SIMs[1].GetNumber())
	assert.Equal(t, "A1", evt.SIMs[1].Label(), "falls back to carrier without a display name")
	assert.Equal(t, 1, evt.DefaultSMSSIM().Sub)
	assert.Nil(t, evt.BySub(3))
}

func TestParseSMS(t *testing.T) {
	parsed, err := Parse([]byte(exampleSMS), "")
	require.NoError(t, err)
	evt := parsed.(*SMSEvent)
	assert.Equal(t, "sms", evt.Kind)
	assert.Equal(t, DirIn, evt.Dir)
	assert.Equal(t, 7, evt.Sub)
	assert.Equal(t, []string{"a1b2c3d4e5f60718"}, evt.Addrs)
	assert.Equal(t, time.UnixMilli(1795000000123), evt.AtTime())
}

func TestParseHealthAndWarnings(t *testing.T) {
	parsed, err := Parse([]byte(exampleHealth), "david-pixel")
	require.NoError(t, err)
	evt := parsed.(*HealthEvent)
	assert.Equal(t, 10, *evt.Messages.Bucket)
	assert.Empty(t, evt.Warnings())

	bad := strings.Replace(exampleHealth, `"doze_exempt":true`, `"doze_exempt":false`, 1)
	bad = strings.Replace(bad, `"bucket":10`, `"bucket":40`, 1)
	bad = strings.Replace(bad, `"shell":true`, `"shell":false`, 1)
	parsed, err = Parse([]byte(bad), "david-pixel")
	require.NoError(t, err)
	warnings := parsed.(*HealthEvent).Warnings()
	assert.Len(t, warnings, 3)
	assert.Contains(t, warnings[0], "Doze")
	assert.Contains(t, warnings[1], "bucket 40")

	nulls := `{"v":1,"phone":"david-pixel","type":"health","time":1,"messages":{"doze_exempt":null,"bucket":null},"shell":null,"network":null}`
	parsed, err = Parse([]byte(nulls), "david-pixel")
	require.NoError(t, err)
	assert.Empty(t, parsed.(*HealthEvent).Warnings(), "unknown fields aren't warnings")

	noMessages := `{"v":1,"phone":"david-pixel","type":"health","time":1}`
	parsed, err = Parse([]byte(noMessages), "david-pixel")
	require.NoError(t, err)
	assert.Len(t, parsed.(*HealthEvent).Warnings(), 1)
}

func TestParsePong(t *testing.T) {
	parsed, err := Parse([]byte(examplePong), "david-pixel")
	require.NoError(t, err)
	assert.Equal(t, "abc", parsed.(*PongEvent).ID)
}

func TestParseIgnored(t *testing.T) {
	_, err := Parse([]byte(exampleSMS), "other-phone")
	assert.ErrorIs(t, err, ErrWrongPhone)
	_, err = Parse([]byte(strings.Replace(exampleSMS, `"v":1`, `"v":2`, 1)), "")
	assert.ErrorIs(t, err, ErrWrongVersion)
	_, err = Parse([]byte(`{"v":1,"phone":"david-pixel","type":"something-new","time":1}`), "david-pixel")
	assert.ErrorIs(t, err, ErrUnknownType)
	_, err = Parse([]byte(`{"v":1,"phone":"david-pixel","type":"ping","time":1,"id":"x"}`), "david-pixel")
	assert.ErrorIs(t, err, ErrUnknownType, "the bridge doesn't read its own messages")
	_, err = Parse([]byte(`not json`), "")
	assert.Error(t, err)
}

func TestOutgoingMessages(t *testing.T) {
	data, err := json.Marshal(&StateEvent{
		Envelope: Envelope{V: 1, Phone: "david-pixel", Type: TypeState, Time: 1795000000},
		State:    StatePhoneNotResponding,
		Detail:   "no response",
	})
	require.NoError(t, err)
	assert.JSONEq(t, `{"v":1,"phone":"david-pixel","type":"state","time":1795000000,"state":"phone-not-responding","detail":"no response"}`, string(data))
	data, err = json.Marshal(&PingEvent{Envelope: Envelope{V: 1, Phone: "david-pixel", Type: TypePing, Time: 5}, ID: "p1"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"v":1,"phone":"david-pixel","type":"ping","time":5,"id":"p1"}`, string(data))
}

func TestNormalizeE164(t *testing.T) {
	tests := []struct {
		name, in, cc, out string
		ok                bool
	}{
		// Rule 1: only digits, whitespace and + - ( ) . / are allowed
		{"separators", "+43 (660) 123-45/678", "", "+4366012345678", true},
		{"dots", "+43.660.12345678", "", "+4366012345678", true},
		{"alphanumeric", "A1-Info", "43", "", false},
		{"alphanumeric upper", "BANK-ALERT", "43", "", false},
		{"email", "someone@example.com", "", "", false},
		{"empty", "", "", "", false},
		// Rule 2: + or 00 with 8 to 15 digits not starting with 0
		{"plus", "+4366012345678", "", "+4366012345678", true},
		{"plus spaces", "+43 660 123 45 678", "", "+4366012345678", true},
		{"double zero", "004366012345678", "", "+4366012345678", true},
		{"plus 8 digits", "+43123456", "", "+43123456", true},
		{"plus 7 digits", "+4312345", "", "", false},
		{"plus 15 digits", "+123456789012345", "", "+123456789012345", true},
		{"plus 16 digits", "+1234567890123456", "", "", false},
		{"plus leading 0", "+0123456789", "", "", false},
		{"double zero 7 digits", "004312345", "", "", false},
		{"double zero leading 0", "0004366012345", "43", "", false},
		{"second plus", "+43+660123456", "", "", false},
		{"foreign with cc", "+1 650-555-1234", "43", "+16505551234", true},
		// Rule 3: 6 digits or fewer are short codes
		{"short code", "6505", "43", "", false},
		{"short code 6", "012345", "43", "", false},
		{"short code spaced", " 65 05 ", "43", "", false},
		// Rule 4: national numbers with a trunk 0 get the default country code
		{"national", "0664 1234567", "43", "+436641234567", true},
		{"national 7 digits", "0664123", "43", "+43664123", true},
		{"national no cc", "066012345678", "", "", false},
		{"national bad cc", "0660 12345678", "+43", "", false},
		{"national without trunk 0", "6641234567", "43", "", false},
		{"national too long", "0123456789012345", "43", "", false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			out, ok := NormalizeE164(test.in, test.cc)
			assert.Equal(t, test.ok, ok, "ok for %q (cc %q)", test.in, test.cc)
			assert.Equal(t, test.out, out, "output for %q (cc %q)", test.in, test.cc)
		})
	}
}

func sha16(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

func TestHashNumber(t *testing.T) {
	// The contract's vectors (GmessagesTest.kt)
	assert.Equal(t, "18394f4611267280", HashNumber("0664 1234567", "43"))
	assert.Equal(t, "18394f4611267280", HashNumber("+436641234567", "43"))
	assert.Equal(t, "53bc54a568ccbd8f", HashNumber("Spusu Info", "43"))

	assert.Equal(t, sha16("+4366012345678"), HashNumber("+43 660 12345678", ""))
	assert.Equal(t, sha16("+4366012345678"), HashNumber("066012345678", "43"))
	assert.Len(t, HashNumber("+4366012345678", ""), 16)
	// Not normalizable: as given, lower-cased, without spaces
	assert.Equal(t, sha16("a1-info"), HashNumber("A1-Info", ""))
	assert.Equal(t, sha16("bank-alert"), HashNumber("BANK-ALERT", "43"))
	assert.Equal(t, sha16("6505"), HashNumber(" 65 05 ", "43"))
	assert.Equal(t, sha16("mybank"), HashNumber("My Bank", ""))
	assert.Equal(t, sha16("+4312345"), HashNumber("+43 12345", "43"), "too few digits after +")
	assert.Equal(t, "+4366012345678", CanonicalNumber("0043 660 12345678", ""))
}

func sms(dir string, at time.Time, addrs ...string) *SMSEvent {
	return &SMSEvent{Kind: "sms", Dir: dir, Sub: 1, At: at.UnixMilli(), Addrs: addrs, Status: SMSStatusComplete}
}

func TestMatches(t *testing.T) {
	now := time.Now()
	msg := &SeenMessage{ConversationID: "1", Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}}
	assert.True(t, Matches(sms(DirIn, now.Add(-30*time.Second), "aa"), msg))
	assert.False(t, Matches(sms(DirOut, now, "aa"), msg), "direction")
	assert.False(t, Matches(sms(DirIn, now.Add(-3*time.Minute), "aa"), msg), "too far apart")
	assert.False(t, Matches(sms(DirIn, now, "bb"), msg), "other participant")
	rcs := *msg
	rcs.Protocol = ProtocolRCS
	assert.False(t, Matches(sms(DirIn, now, "aa"), &rcs), "RCS isn't in the SMS provider")
	unknown := *msg
	unknown.Protocol = ""
	assert.True(t, Matches(sms(DirIn, now, "aa"), &unknown))

	group := &SeenMessage{Timestamp: now, Outgoing: true, Protocol: ProtocolMMS, ParticipantHashes: []string{"aa", "bb", "cc"}}
	mms := func(addrs ...string) *SMSEvent {
		evt := sms(DirOut, now, addrs...)
		evt.Kind = ProtocolMMS
		return evt
	}
	assert.True(t, Matches(mms("cc", "aa", "bb"), group))
	assert.False(t, Matches(mms("aa", "bb"), group), "subset of several addresses")
	assert.True(t, Matches(mms("bb"), group), "single address in group")
	assert.False(t, Matches(mms(), group), "no addresses")
}

func TestShouldCheck(t *testing.T) {
	now := time.Now()
	assert.True(t, ShouldCheck(sms(DirIn, now, "aa"), now))
	old := sms(DirIn, now.Add(-time.Hour), "aa")
	assert.False(t, ShouldCheck(old, now))
	pending := sms(DirOut, now, "aa")
	pending.Status = SMSStatusPending
	assert.True(t, ShouldCheck(pending, now))
	pending.Status = "something"
	assert.False(t, ShouldCheck(pending, now))
	assert.False(t, ShouldCheck(sms("sideways", now, "aa"), now))
}

func TestMatcher(t *testing.T) {
	now := time.Now()
	m := NewMatcher()

	// The message arrives before the SMS event
	assert.Nil(t, m.AddSeen(&SeenMessage{ConversationID: "1", MessageID: "m1", Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}}, now))
	pending, matched := m.AddSMS(sms(DirIn, now, "aa"), now)
	assert.False(t, pending)
	require.NotNil(t, matched)
	assert.Equal(t, "1", matched.ConversationID)
	assert.Equal(t, 0, m.PendingCount())

	// The SMS event arrives before the message
	evt := sms(DirIn, now, "bb")
	pending, matched = m.AddSMS(evt, now)
	assert.True(t, pending)
	assert.Nil(t, matched)
	assert.Equal(t, 1, m.PendingCount())
	assert.Same(t, evt, m.AddSeen(&SeenMessage{ConversationID: "2", MessageID: "m2", Timestamp: now.Add(time.Second), Protocol: ProtocolSMS, ParticipantHashes: []string{"bb"}}, now.Add(time.Second)))
	assert.Equal(t, 0, m.PendingCount())

	// One message matches only one row: a second row is pending, and a status update of the same
	// message doesn't count as another message
	m.AddSeen(&SeenMessage{ConversationID: "3", MessageID: "m3", Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"cc"}}, now)
	m.AddSeen(&SeenMessage{ConversationID: "3", MessageID: "m3", Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"cc"}}, now)
	_, matched = m.AddSMS(sms(DirIn, now, "cc"), now)
	assert.NotNil(t, matched)
	pending, _ = m.AddSMS(sms(DirIn, now.Add(time.Second), "cc"), now)
	assert.True(t, pending)

	// Unchecked events are neither pending nor matched
	pending, matched = m.AddSMS(sms(DirIn, now.Add(-time.Hour), "aa"), now)
	assert.False(t, pending)
	assert.Nil(t, matched)

	// The missed one is reported after MissedAfter, and only once
	assert.Empty(t, m.TakeMissed(now.Add(time.Minute)))
	missed := m.TakeMissed(now.Add(MissedAfter))
	require.Len(t, missed, 1)
	assert.Equal(t, []string{"cc"}, missed[0].Addrs)
	assert.Empty(t, m.TakeMissed(now.Add(time.Hour)))
}

func TestMatchesKindAndSIM(t *testing.T) {
	now := time.Now()
	smsMsg := &SeenMessage{Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}}
	mmsMsg := &SeenMessage{Timestamp: now, Protocol: ProtocolMMS, ParticipantHashes: []string{"aa"}}
	mmsEvt := sms(DirIn, now, "aa")
	mmsEvt.Kind = ProtocolMMS
	assert.False(t, Matches(sms(DirIn, now, "aa"), mmsMsg), "an MMS isn't the SMS row")
	assert.False(t, Matches(mmsEvt, smsMsg), "an SMS isn't the MMS row")
	assert.True(t, Matches(mmsEvt, mmsMsg))

	out := &SeenMessage{Timestamp: now, Outgoing: true, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}, Sub: 2}
	evt := sms(DirOut, now, "aa") // sub 1
	assert.False(t, Matches(evt, out), "sent from another SIM")
	evt.Sub = 2
	assert.True(t, Matches(evt, out))
	evt.Sub = -1
	assert.True(t, Matches(evt, out), "unknown subscription")
	out.Sub = 0
	evt.Sub = 1
	assert.True(t, Matches(evt, out), "Google didn't name the SIM")
}

// An outgoing SMS goes out as pending and then as complete: one row, one Google message.
func TestMatcherRowStatusUpdates(t *testing.T) {
	now := time.Now()
	m := NewMatcher()
	pendingEvt := sms(DirOut, now, "aa")
	pendingEvt.Status = SMSStatusPending
	isPending, _ := m.AddSMS(pendingEvt, now)
	assert.True(t, isPending)
	completeEvt := sms(DirOut, now, "aa")
	isPending, _ = m.AddSMS(completeEvt, now.Add(time.Second))
	assert.True(t, isPending, "the update replaces the pending row")
	assert.Equal(t, 1, m.PendingCount())
	assert.Same(t, completeEvt, m.AddSeen(&SeenMessage{MessageID: "o1", Timestamp: now, Outgoing: true, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}}, now.Add(2*time.Second)))
	assert.Equal(t, 0, m.PendingCount())

	// A late status update of the matched row is neither pending nor missed
	failedEvt := sms(DirOut, now, "aa")
	failedEvt.Status = SMSStatusFailed
	isPending, matched := m.AddSMS(failedEvt, now.Add(3*time.Second))
	assert.False(t, isPending)
	assert.Nil(t, matched)
	assert.Empty(t, m.TakeMissed(now.Add(time.Hour)))

	// The same when the Google message came first
	m.AddSeen(&SeenMessage{MessageID: "o2", Timestamp: now, Outgoing: true, Protocol: ProtocolSMS, ParticipantHashes: []string{"bb"}}, now)
	pendingEvt = sms(DirOut, now, "bb")
	pendingEvt.Status = SMSStatusPending
	_, matched = m.AddSMS(pendingEvt, now)
	assert.NotNil(t, matched)
	isPending, matched = m.AddSMS(sms(DirOut, now, "bb"), now.Add(time.Second))
	assert.False(t, isPending)
	assert.Nil(t, matched)
	assert.Empty(t, m.TakeMissed(now.Add(time.Hour)))
}

// A recent MMS from a contact must not stand in for a missed SMS from them.
func TestMatcherMMSDoesNotConsumeSMS(t *testing.T) {
	now := time.Now()
	m := NewMatcher()
	m.AddSeen(&SeenMessage{MessageID: "mms1", Timestamp: now, Protocol: ProtocolMMS, ParticipantHashes: []string{"aa"}}, now)
	isPending, matched := m.AddSMS(sms(DirIn, now, "aa"), now)
	assert.True(t, isPending)
	assert.Nil(t, matched)
	missed := m.TakeMissed(now.Add(MissedAfter))
	require.Len(t, missed, 1)
	assert.Equal(t, ProtocolSMS, missed[0].Kind)
	// A missed row reported once isn't reported again for a later status update
	isPending, _ = m.AddSMS(sms(DirIn, now, "aa"), now.Add(MissedAfter+time.Second))
	assert.False(t, isPending)
}

func TestRowKey(t *testing.T) {
	a := sms(DirOut, time.UnixMilli(1000), "bb", "aa")
	b := sms(DirOut, time.UnixMilli(1000), "aa", "bb")
	b.Status = SMSStatusPending
	b.Sub = 3
	assert.Equal(t, RowKey(a), RowKey(b), "status, SIM and address order don't change the row")
	c := sms(DirOut, time.UnixMilli(1001), "aa", "bb")
	assert.NotEqual(t, RowKey(a), RowKey(c))
	c.At = 1000
	c.Kind = ProtocolMMS
	assert.NotEqual(t, RowKey(a), RowKey(c))
}

func TestMatcherPrunesSeen(t *testing.T) {
	now := time.Now()
	m := NewMatcher()
	m.AddSeen(&SeenMessage{Timestamp: now.Add(-10 * time.Minute), ParticipantHashes: []string{"aa"}}, now.Add(-10*time.Minute))
	m.AddSeen(&SeenMessage{Timestamp: now, ParticipantHashes: []string{"bb"}}, now.Add(25*time.Minute))
	assert.Len(t, m.seen, 1, "the old one was pruned")
	m.AddSeen(&SeenMessage{Timestamp: now.Add(-time.Hour), ParticipantHashes: []string{"cc"}}, now)
	assert.Len(t, m.seen, 1, "too old to store")
}

func TestReadStream(t *testing.T) {
	stream := `{"id":"1","time":1,"event":"open","topic":"t"}
{"id":"2","time":2,"event":"message","topic":"t","message":"{\"v\":1}"}

garbage
{"id":"3","time":3,"event":"keepalive","topic":"t"}
{"id":"4","time":4,"event":"message","topic":"t","message":"second"}
`
	var got []string
	var lines int
	lastID, err := readStream(strings.NewReader(stream), func() { lines++ }, func(msg *NtfyMessage) {
		got = append(got, msg.Message)
	})
	assert.Equal(t, "4", lastID)
	assert.Error(t, err)
	assert.Equal(t, []string{`{"v":1}`, "second"}, got)
	assert.Equal(t, 6, lines, "every line counts as a sign of life")
}

func TestTopicURL(t *testing.T) {
	n := &Ntfy{BaseURL: "https://ntfy.example.com/"}
	u, err := n.topicURL("prism-gmessages", "/json")
	require.NoError(t, err)
	assert.Equal(t, "https://ntfy.example.com/prism-gmessages/json", u)
	_, err = (&Ntfy{BaseURL: "ftp://x"}).topicURL("t", "")
	assert.Error(t, err)
}
