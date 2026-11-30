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

func TestMatchAgentSIMsByCarrier(t *testing.T) {
	one := func(sims ...phoneagent.SIM) *simEntry {
		list := buildSIMList([]*gmproto.SIMCard{card("5", 1, "spusu", "", true)}, &phoneagent.SIMsEvent{SIMs: sims})
		return list[0]
	}
	entry := one(agentSIM(1, true, "", "spusu", "One"), agentSIM(2, true, "", "spusu", "Two"))
	assert.Nil(t, entry.Agent, "two active profiles of one carrier")
	assert.False(t, entry.Uncertain, "both are active, so Google's SIM is active either way")
	entry = one(agentSIM(1, true, "", "spusu", "One"), agentSIM(2, false, "", "spusu", "Two"))
	assert.Equal(t, 1, entry.Agent.Sub, "prefers the only active one")

	// A subscription matched by number isn't matched again by carrier
	list := buildSIMList([]*gmproto.SIMCard{
		card("5", 1, "spusu", "+43 660 2222222", true),
		card("6", 2, "spusu", "", true),
	}, &phoneagent.SIMsEvent{SIMs: []phoneagent.SIM{
		agentSIM(1, true, "+436602222222", "spusu", "Private"),
		agentSIM(2, false, "", "spusu", "Work"),
	}})
	assert.Equal(t, 1, list[0].Agent.Sub)
	require.NotNil(t, list[1].Agent)
	assert.Equal(t, 2, list[1].Agent.Sub)
	assert.False(t, list[1].Active)
}

// Two profiles of one carrier, without numbers: the phone reports SIM 1 disabled and SIM 2 active,
// Google Messages lists both as active. Carrier names can't say which of Google's SIMs is which,
// so neither is matched, and a room whose SIM is gone must not fall back to either of them.
func TestSelectSIMAmbiguousCarrier(t *testing.T) {
	cards := []*gmproto.SIMCard{
		card("10", 1, "spusu", "", true),
		card("20", 2, "spusu", "", true),
		card("30", 3, "A1", "", false),
	}
	agent := &phoneagent.SIMsEvent{
		DefaultSMSSub: ptr.Ptr(2),
		SIMs: []phoneagent.SIM{
			agentSIM(1, false, "", "spusu", "Old"),
			agentSIM(2, true, "", "spusu", "New"),
		},
	}
	list := buildSIMList(cards, agent)
	for _, entry := range list[:2] {
		assert.Nil(t, entry.Agent, "matched one-to-one only")
		assert.True(t, entry.Active, "Google's own state counts")
		assert.True(t, entry.Uncertain)
	}

	// The room's own SIM per Google, with a notice saying it's a guess
	sel := selectSIM(list, agent, "", "", "10")
	assert.False(t, sel.Fallback)
	assert.False(t, sel.NoSIM)
	assert.Equal(t, "10", sel.ParticipantID())
	assert.Equal(t, "uncertain:10", sel.NoticeKey())
	assert.Contains(t, sel.Notice(), "doesn't say which")

	// The room's SIM is gone: no fallback to a SIM that may be the disabled one
	sel = selectSIM(list, agent, "", "", "30")
	assert.True(t, sel.Fallback)
	assert.True(t, sel.NoSIM)
	assert.True(t, sel.Ambiguous)
	assert.Nil(t, sel.SIM)
	assert.Equal(t, "30>?", sel.NoticeKey())
	assert.Contains(t, sel.SendError(), "choose a SIM")

	// An override of an uncertain SIM is the room's own choice
	sel = selectSIM(list, agent, "20", "", "30")
	assert.Equal(t, "20", sel.ParticipantID())
	assert.False(t, sel.NoSIM)

	// With numbers the match is certain, and the fallback goes to the phone's default SMS SIM
	cards[0] = card("10", 1, "spusu", "+43 660 1111111", true)
	cards[1] = card("20", 2, "spusu", "+43 660 2222222", true)
	agent.SIMs[0] = agentSIM(1, false, "+436601111111", "spusu", "Old")
	agent.SIMs[1] = agentSIM(2, true, "+436602222222", "spusu", "New")
	list = buildSIMList(cards, agent)
	assert.False(t, list[0].Active)
	sel = selectSIM(list, agent, "", "", "30")
	assert.Equal(t, "20", sel.ParticipantID())
	assert.Equal(t, "30>20", sel.NoticeKey())
}

// With several SIMs, one without payload can't be sent from, and when no SIM can be, the
// selection says so.
func TestSelectSIMUnusable(t *testing.T) {
	noPayload := card("2", 1, "spusu", "", true)
	noPayload.SIMData.SIMPayload = nil
	otherNoPayload := card("3", 2, "A1", "", true)
	otherNoPayload.SIMData.SIMPayload = nil
	list := buildSIMList([]*gmproto.SIMCard{noPayload, otherNoPayload}, nil)
	assert.False(t, list[0].Active)
	assert.False(t, list[1].Active)
	// One with payload: the other one still can't be used
	mixed := buildSIMList([]*gmproto.SIMCard{noPayload, card("3", 2, "A1", "", false)}, nil)
	assert.False(t, mixed[0].Active)
	sel := selectSIM(list, nil, "", "", "2")
	assert.True(t, sel.NoSIM)
	assert.Nil(t, sel.Card())
	assert.Contains(t, sel.SendError(), "not active")
	assert.True(t, noUsableSIM(list), "phoneHasNoSIM agrees")

	// No conversation default and nothing active
	sel = selectSIM(list, nil, "", "", "")
	assert.True(t, sel.NoSIM)
	assert.False(t, sel.Fallback)
	assert.Contains(t, sel.SendError(), "No SIM is active")
}

// The phone's default SMS SIM can't be matched by carrier name exactly, but it's the only SIM left
// unmatched on both sides: a room without a usable SIM of its own sends from it.
func TestSelectSIMUnmatchedDefault(t *testing.T) {
	cards := []*gmproto.SIMCard{
		card("71", 1, "A1", "+43 664 1111111", true),
		card("2", 2, "spusu", "", true),
	}
	agent := &phoneagent.SIMsEvent{
		DefaultSMSSub: ptr.Ptr(2),
		SIMs: []phoneagent.SIM{
			agentSIM(1, true, "+436641111111", "A1", ""),
			agentSIM(2, true, "", "Telekom", "Second line"),
		},
	}
	list := buildSIMList(cards, agent)
	require.Nil(t, list[1].Agent, "carrier names don't match")
	for _, convDefault := range []string{"40", ""} {
		sel := selectSIM(list, agent, "", "", convDefault)
		assert.False(t, sel.NoSIM, convDefault)
		assert.Equal(t, "2", sel.ParticipantID(), convDefault)
		assert.Equal(t, simSourceDefault, sel.Source)
	}

	// Another unmatched active subscription could be Google's unmatched SIM: no guess
	agent.SIMs = append(agent.SIMs, agentSIM(3, true, "", "Drei", ""))
	list = buildSIMList(cards, agent)
	sel := selectSIM(list, agent, "", "", "40")
	assert.True(t, sel.NoSIM)
	assert.True(t, sel.Ambiguous)
	agent.SIMs = agent.SIMs[:2]

	// Two unmatched Google SIMs: no guess
	cards = append(cards, card("9", 3, "Drei", "", true))
	list = buildSIMList(cards, agent)
	sel = selectSIM(list, agent, "", "", "40")
	assert.True(t, sel.NoSIM)
	assert.True(t, sel.Ambiguous)
	assert.Contains(t, sel.SendError(), "doesn't say which")
}

// The phone reports spusu's carrier as "spusu mobile", Google Messages as "spusu".
func TestMatchAgentSIMsCarrierPrefix(t *testing.T) {
	cards := []*gmproto.SIMCard{
		card("71", 1, "A1", "+43 664 1111111", true),
		card("2", 2, "spusu", "", true),
	}
	agent := &phoneagent.SIMsEvent{
		DefaultSMSSub: ptr.Ptr(2),
		SIMs: []phoneagent.SIM{
			agentSIM(1, true, "+436641111111", "A1", ""),
			agentSIM(2, true, "", "spusu mobile", ""),
		},
	}
	list := buildSIMList(cards, agent)
	require.NotNil(t, list[1].Agent)
	assert.Equal(t, 2, list[1].Agent.Sub)
	sel := selectSIM(list, agent, "", "", "40")
	assert.Equal(t, "2", sel.ParticipantID())

	assert.True(t, carrierPrefixMatch("SPUSU", "spusu mobile"))
	assert.True(t, carrierPrefixMatch("A1 Telekom", "a1"))
	assert.False(t, carrierPrefixMatch("A1", "A12"), "whole words only")
	assert.False(t, carrierPrefixMatch("", "spusu"))

	// Two subscriptions that roughly match: neither is picked
	agent.SIMs = append(agent.SIMs, agentSIM(3, false, "", "Spusu Business", ""))
	list = buildSIMList(cards, agent)
	assert.Nil(t, list[1].Agent)

	// An exact name elsewhere wins over a rough match
	list = buildSIMList([]*gmproto.SIMCard{
		card("2", 1, "spusu", "", true),
		card("3", 2, "spusu mobile", "", true),
	}, &phoneagent.SIMsEvent{SIMs: []phoneagent.SIM{agentSIM(5, true, "", "spusu mobile", "")}})
	assert.Nil(t, list[0].Agent)
	require.NotNil(t, list[1].Agent)
	assert.Equal(t, 5, list[1].Agent.Sub)
}

// Google lists a SIM without payload (single-SIM phones): the bridge sends like upstream, from
// that SIM without a payload.
func TestSelectSIMSingleWithoutPayload(t *testing.T) {
	only := card("1", 0, "A1", "", true)
	only.SIMData.SIMPayload = nil
	list := buildSIMList([]*gmproto.SIMCard{only}, nil)
	require.True(t, list[0].Active)
	sel := selectSIM(list, nil, "", "", "1")
	assert.False(t, sel.NoSIM)
	assert.Equal(t, "1", sel.ParticipantID())
	assert.Nil(t, sel.Card().GetSIMData().GetSIMPayload())
	assert.False(t, noUsableSIM(list))

	// An inactive second SIM doesn't change that
	list = buildSIMList([]*gmproto.SIMCard{only, card("2", 0, "spusu", "", false)}, nil)
	list[1].Card.SIMData.SIMPayload = nil
	assert.Equal(t, "1", selectSIM(list, nil, "", "", "1").ParticipantID())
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

	// No SIM is active at all: sending fails
	none := buildSIMList([]*gmproto.SIMCard{card("2", 1, "spusu", "", false)}, nil)
	sel = selectSIM(none, nil, "", "", "2")
	assert.True(t, sel.Fallback)
	assert.True(t, sel.NoSIM)
	assert.Nil(t, sel.SIM)
	assert.Nil(t, sel.Card())
	assert.Contains(t, sel.FallbackReason(), "no other SIM is active")
	assert.Equal(t, sel.FallbackReason(), sel.SendError())
	assert.Equal(t, "SIM: none usable", simTopic(sel))

	// SIMs not known yet: keep upstream behavior
	sel = selectSIM(nil, nil, "", "", "2")
	assert.False(t, sel.Fallback)
	assert.False(t, sel.NoSIM)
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
