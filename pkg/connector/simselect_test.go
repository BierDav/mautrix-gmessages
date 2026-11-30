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

package connector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

func card(id string, simNumber int32, carrier, number string, active bool) *gmproto.SIMCard {
	int1 := int64(1)
	if !active {
		int1 = -1
	}
	return &gmproto.SIMCard{
		RCSChats: &gmproto.RCSChats{Enabled: true},
		SIMData: &gmproto.SIMData{
			SIMPayload:               &gmproto.SIMPayload{Two: 2, SIMNumber: simNumber},
			CarrierName:              carrier,
			Int1:                     int1,
			FormattedPhoneNumber:     number,
			InternationalPhoneNumber: number,
		},
		SIMParticipant: &gmproto.SIMParticipant{ID: id},
	}
}

func agentSIM(sub int, active bool, number, carrier, name string) phoneagent.SIM {
	sim := phoneagent.SIM{Sub: sub, Active: active, Carrier: carrier, Name: name}
	if number != "" {
		sim.Number = &number
	}
	return sim
}

// The owner's setup: two active eSIMs, with Google's participant IDs 2 and 71.
func twoSIMs() []*gmproto.SIMCard {
	return []*gmproto.SIMCard{
		card("71", 2, "A1", "+43 664 1111111", true),
		card("2", 1, "spusu", "+43 660 2222222", true),
	}
}

func TestBuildSIMList(t *testing.T) {
	list := buildSIMList(twoSIMs(), nil)
	require.Len(t, list, 2)
	assert.Equal(t, "2", list[0].ParticipantID, "sorted by SIM number")
	assert.Equal(t, 1, list[0].Index)
	assert.Equal(t, "spusu", list[0].Label)
	assert.Equal(t, "+436602222222", list[0].Number)
	assert.Equal(t, "spusu (+43 660 2222222)", list[0].Describe())
	assert.True(t, list[1].Active)

	agent := &phoneagent.SIMsEvent{
		DefaultSMSSub: ptr.Ptr(7),
		SIMs: []phoneagent.SIM{
			agentSIM(1, true, "+436602222222", "spusu", "Private"),
			agentSIM(7, false, "", "A1", "Work"),
		},
	}
	list = buildSIMList(twoSIMs(), agent)
	assert.Equal(t, "Private", list[0].Label, "agent display name, matched by number")
	assert.Equal(t, 1, list[0].Agent.Sub)
	assert.Equal(t, "Work", list[1].Label, "matched by carrier")
	assert.False(t, list[1].Active, "agent says the profile is disabled")

	noName := buildSIMList([]*gmproto.SIMCard{card("5", 1, "", "", true)}, nil)
	assert.Equal(t, "SIM 1", noName[0].Label)
	assert.Equal(t, "SIM 1", noName[0].Describe())

	assert.Empty(t, buildSIMList([]*gmproto.SIMCard{{}}, nil), "SIMs without participant ID are skipped")
}

func TestMatchAgentSIMAmbiguousCarrier(t *testing.T) {
	entry := &simEntry{Carrier: "spusu"}
	sims := []phoneagent.SIM{
		agentSIM(1, true, "", "spusu", "One"),
		agentSIM(2, true, "", "spusu", "Two"),
	}
	assert.Nil(t, matchAgentSIM(entry, sims), "two active profiles of one carrier")
	sims[1].Active = false
	assert.Equal(t, 1, matchAgentSIM(entry, sims).Sub, "prefers the only active one")
}

func TestSelectSIM(t *testing.T) {
	list := buildSIMList(twoSIMs(), nil)

	sel := selectSIM(list, nil, "", "", "71")
	assert.Equal(t, "71", sel.ParticipantID())
	assert.Equal(t, simSourceConversation, sel.Source)
	assert.False(t, sel.Fallback)
	assert.Empty(t, sel.NoticeKey())

	sel = selectSIM(list, nil, "2", "", "71")
	assert.Equal(t, "2", sel.ParticipantID())
	assert.Equal(t, simSourceOverride, sel.Source)

	// The conversation's SIM was switched out: fall back to the default SMS SIM
	sel = selectSIM(list, nil, "", "", "40")
	assert.True(t, sel.Fallback)
	assert.Equal(t, simSourceDefault, sel.Source)
	assert.Equal(t, "2", sel.ParticipantID(), "first active SIM without agent")
	assert.Equal(t, "40>2", sel.NoticeKey())
	assert.Contains(t, sel.FallbackReason(), "no longer on the phone")
	assert.Contains(t, sel.FallbackReason(), "spusu (+43 660 2222222)")

	// With the agent, the default SMS subscription wins
	agent := &phoneagent.SIMsEvent{
		DefaultSMSSub: ptr.Ptr(7),
		SIMs: []phoneagent.SIM{
			agentSIM(1, true, "+436602222222", "spusu", ""),
			agentSIM(7, true, "+436641111111", "A1", ""),
		},
	}
	listWithAgent := buildSIMList(twoSIMs(), agent)
	sel = selectSIM(listWithAgent, agent, "", "", "40")
	assert.Equal(t, "71", sel.ParticipantID())

	// The SIM is listed but inactive
	inactive := buildSIMList([]*gmproto.SIMCard{
		card("2", 1, "spusu", "+43 660 2222222", true),
		card("71", 2, "A1", "+43 664 1111111", false),
	}, nil)
	sel = selectSIM(inactive, nil, "", "", "71")
	assert.True(t, sel.Fallback)
	assert.Equal(t, "2", sel.ParticipantID())
	require.NotNil(t, sel.Wanted)
	assert.Contains(t, sel.FallbackReason(), "A1 (+43 664 1111111) is not active")

	// A stale override falls back to the conversation's SIM first
	sel = selectSIM(list, nil, "99", "", "71")
	assert.True(t, sel.Fallback)
	assert.Equal(t, "71", sel.ParticipantID())
	assert.Equal(t, simSourceConversation, sel.Source)
	assert.Equal(t, "99>71", sel.NoticeKey())

	// An override whose profile came back with a new participant ID is found by number
	sel = selectSIM(list, nil, "99", "+436641111111", "2")
	assert.False(t, sel.Fallback)
	assert.Equal(t, "71", sel.ParticipantID())
	assert.Equal(t, simSourceOverride, sel.Source)

	// No conversation default: the default SIM is used without a fallback
	sel = selectSIM(list, nil, "", "", "")
	assert.False(t, sel.Fallback)
	assert.Equal(t, "2", sel.ParticipantID())

	// No SIM is active at all
	none := buildSIMList([]*gmproto.SIMCard{card("2", 1, "spusu", "", false)}, nil)
	sel = selectSIM(none, nil, "", "", "2")
	assert.True(t, sel.Fallback)
	assert.Nil(t, sel.SIM)
	assert.Nil(t, sel.Card())
	assert.Equal(t, "2", sel.ParticipantID(), "still sends as the wanted SIM")
	assert.Contains(t, sel.FallbackReason(), "no other SIM is active")
	assert.Equal(t, "SIM: none active", simTopic(sel))

	// SIMs not known yet: keep upstream behavior
	sel = selectSIM(nil, nil, "", "", "2")
	assert.False(t, sel.Fallback)
	assert.Equal(t, "2", sel.ParticipantID())
	assert.Empty(t, simTopic(sel))
}

func TestSIMTopic(t *testing.T) {
	list := buildSIMList(twoSIMs(), nil)
	assert.Equal(t, "SIM: A1 (+43 664 1111111)", simTopic(selectSIM(list, nil, "", "", "71")))
	assert.Equal(t, "SIM: spusu (+43 660 2222222) (room's own SIM is inactive)", simTopic(selectSIM(list, nil, "", "", "40")))
}

func TestParseSIMChoice(t *testing.T) {
	agent := &phoneagent.SIMsEvent{SIMs: []phoneagent.SIM{
		agentSIM(1, true, "+436602222222", "spusu", "Private"),
	}}
	list := buildSIMList(twoSIMs(), agent)
	for arg, want := range map[string]string{
		"1":               "2",
		"#2":              "71",
		"private":         "2",
		"spusu":           "2",
		"a1":              "71",
		"1111111":         "71",
		"+43 664 1111111": "71",
		"priv":            "2",
	} {
		entry, err := parseSIMChoice(list, arg)
		if assert.NoError(t, err, arg) {
			assert.Equal(t, want, entry.ParticipantID, arg)
		}
	}
	for _, arg := range []string{"3", "0", "", "telekom"} {
		_, err := parseSIMChoice(list, arg)
		assert.Error(t, err, arg)
	}
	same := buildSIMList([]*gmproto.SIMCard{card("1", 1, "spusu", "", true), card("2", 2, "spusu", "", true)}, nil)
	_, err := parseSIMChoice(same, "spusu")
	assert.ErrorContains(t, err, "several")
}

func TestFormatSIMList(t *testing.T) {
	list := buildSIMList([]*gmproto.SIMCard{
		card("2", 1, "spusu", "+43 660 2222222", true),
		card("71", 2, "A1", "+43 664 1111111", false),
	}, nil)
	assert.Equal(t,
		"1. spusu (+43 660 2222222) [RCS, this room]\n2. A1 (+43 664 1111111) [inactive, RCS]",
		formatSIMList(list, list[0]))
	assert.Contains(t, formatSIMList(nil, nil), "hasn't reported")
}

func TestExtractSIMFromIdentifier(t *testing.T) {
	rest, choice := extractSIMFromIdentifier("+43 660 1234567 sim:2")
	assert.Equal(t, "+43 660 1234567", rest)
	assert.Equal(t, "2", choice)
	rest, choice = extractSIMFromIdentifier("SIM=work +436601234567")
	assert.Equal(t, "+436601234567", rest)
	assert.Equal(t, "work", choice)
	rest, choice = extractSIMFromIdentifier("+436601234567")
	assert.Equal(t, "+436601234567", rest)
	assert.Empty(t, choice)
}

func TestMessageProtocol(t *testing.T) {
	assert.Equal(t, "", messageProtocol(0))
	assert.Equal(t, "sms", messageProtocol(1))
	assert.Equal(t, "mms", messageProtocol(2))
	assert.Equal(t, "mms", messageProtocol(3))
	assert.Equal(t, "rcs", messageProtocol(4))
}
