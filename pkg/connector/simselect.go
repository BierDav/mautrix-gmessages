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
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

// simEntry is one SIM from Google Messages' SIM list, combined with what the phone agent reports.
type simEntry struct {
	// Index is the 1-based position in the list shown to the user.
	Index         int
	ParticipantID string
	Card          *gmproto.SIMCard
	// Number is the SIM's own number in E.164, or "" if unknown.
	Number    string
	Formatted string
	Carrier   string
	// Label is the agent's display name, else the carrier name, else "SIM n".
	Label string
	// Active is false if Google Messages marks the SIM unusable or the agent reports the profile disabled.
	Active bool
	// Agent is the matching subscription from the phone agent, if any.
	Agent *phoneagent.SIM
}

// Describe returns the label with the number, like "spusu (+43 660 1234567)".
func (s *simEntry) Describe() string {
	if s == nil {
		return "no SIM"
	}
	number := s.Formatted
	if number == "" {
		number = s.Number
	}
	if number != "" && !strings.Contains(s.Label, number) {
		return fmt.Sprintf("%s (%s)", s.Label, number)
	}
	return s.Label
}

func simCardNumber(card *gmproto.SIMCard) string {
	data := card.GetSIMData()
	for _, raw := range []string{data.GetInternationalPhoneNumber(), data.GetFormattedPhoneNumber()} {
		if e164, ok := phoneagent.NormalizeE164(raw, ""); ok {
			return e164
		}
	}
	return ""
}

// buildSIMList combines Google Messages' SIMs with the phone agent's subscriptions (agentSIMs may be nil).
// The list is sorted by Google's SIM number, then participant ID.
func buildSIMList(cards []*gmproto.SIMCard, agentSIMs *phoneagent.SIMsEvent) []*simEntry {
	list := make([]*simEntry, 0, len(cards))
	for _, card := range cards {
		if card.GetSIMParticipant().GetID() == "" {
			continue
		}
		data := card.GetSIMData()
		entry := &simEntry{
			ParticipantID: card.GetSIMParticipant().GetID(),
			Card:          card,
			Number:        simCardNumber(card),
			Formatted:     data.GetFormattedPhoneNumber(),
			Carrier:       data.GetCarrierName(),
			// Google Messages reports SIMs it can't use with -1 here
			Active: data.GetInt1() != -1,
		}
		list = append(list, entry)
	}
	slices.SortFunc(list, func(a, b *simEntry) int {
		return cmp.Or(
			cmp.Compare(a.Card.GetSIMData().GetSIMPayload().GetSIMNumber(), b.Card.GetSIMData().GetSIMPayload().GetSIMNumber()),
			cmp.Compare(len(a.ParticipantID), len(b.ParticipantID)),
			strings.Compare(a.ParticipantID, b.ParticipantID),
		)
	})
	for i, entry := range list {
		entry.Index = i + 1
		if agentSIMs != nil {
			entry.Agent = matchAgentSIM(entry, agentSIMs.SIMs)
		}
		if entry.Agent != nil {
			entry.Active = entry.Active && entry.Agent.Active
			entry.Label = entry.Agent.Label()
		}
		if entry.Label == "" {
			entry.Label = entry.Carrier
		}
		if entry.Label == "" {
			entry.Label = fmt.Sprintf("SIM %d", entry.Index)
		}
	}
	return list
}

// matchAgentSIM finds the agent's subscription for a Google SIM: by number, else by carrier or
// display name if exactly one subscription has it (preferring active ones).
func matchAgentSIM(entry *simEntry, agentSIMs []phoneagent.SIM) *phoneagent.SIM {
	if entry.Number != "" {
		for i := range agentSIMs {
			if num, ok := phoneagent.NormalizeE164(agentSIMs[i].GetNumber(), ""); ok && num == entry.Number {
				return &agentSIMs[i]
			}
		}
	}
	if entry.Carrier == "" {
		return nil
	}
	var matches []*phoneagent.SIM
	for i := range agentSIMs {
		sim := &agentSIMs[i]
		if strings.EqualFold(sim.Carrier, entry.Carrier) || strings.EqualFold(sim.Name, entry.Carrier) {
			matches = append(matches, sim)
		}
	}
	if len(matches) > 1 {
		matches = slices.DeleteFunc(matches, func(sim *phoneagent.SIM) bool {
			return !sim.Active
		})
	}
	if len(matches) == 1 {
		return matches[0]
	}
	return nil
}

func findSIM(list []*simEntry, participantID string) *simEntry {
	if participantID == "" {
		return nil
	}
	for _, entry := range list {
		if entry.ParticipantID == participantID {
			return entry
		}
	}
	return nil
}

func findSIMByNumber(list []*simEntry, number string) *simEntry {
	if number == "" {
		return nil
	}
	for _, entry := range list {
		if entry.Number == number {
			return entry
		}
	}
	return nil
}

// defaultSMSSIM picks the SIM for rooms whose own SIM is unusable: the phone's default SMS
// subscription as reported by the agent, else the first active SIM. It returns nil if no SIM is active.
func defaultSMSSIM(list []*simEntry, agentSIMs *phoneagent.SIMsEvent) *simEntry {
	if def := agentSIMs.DefaultSMSSIM(); def != nil {
		for _, entry := range list {
			if entry.Active && entry.Agent != nil && entry.Agent.Sub == def.Sub {
				return entry
			}
		}
	}
	for _, entry := range list {
		if entry.Active {
			return entry
		}
	}
	return nil
}

type simSource string

const (
	simSourceOverride     simSource = "room setting"
	simSourceConversation simSource = "conversation default"
	simSourceDefault      simSource = "default SMS SIM"
)

// simSelection is the SIM a room sends from and why.
type simSelection struct {
	// SIM is nil if no SIM is known at all, in which case the bridge sends like upstream does.
	SIM    *simEntry
	Source simSource
	// Fallback is set when the SIM the room wants can't be used.
	Fallback bool
	// WantedID is the participant ID of the SIM the room wants (override or conversation default).
	WantedID string
	// Wanted is the wanted SIM if it's still listed (but inactive).
	Wanted *simEntry
}

// ParticipantID returns the participant ID to send as, falling back to the wanted one if no SIM is known.
func (sel simSelection) ParticipantID() string {
	if sel.SIM != nil {
		return sel.SIM.ParticipantID
	}
	return sel.WantedID
}

func (sel simSelection) Card() *gmproto.SIMCard {
	if sel.SIM == nil {
		return nil
	}
	return sel.SIM.Card
}

// NoticeKey identifies the fallback so the room is told only once about it.
func (sel simSelection) NoticeKey() string {
	if !sel.Fallback {
		return ""
	}
	return fmt.Sprintf("%s>%s", sel.WantedID, sel.ParticipantID())
}

// FallbackReason explains a fallback in a room notice.
func (sel simSelection) FallbackReason() string {
	if !sel.Fallback {
		return ""
	}
	var wanted string
	if sel.Wanted != nil {
		wanted = fmt.Sprintf("This room's SIM %s is not active on the phone", sel.Wanted.Describe())
	} else {
		wanted = "This room's SIM is no longer on the phone"
	}
	if sel.SIM == nil {
		return wanted + ", and no other SIM is active. Messages can't be sent until a SIM is active again."
	}
	return fmt.Sprintf("%s, so messages are sent from the %s, %s.", wanted, sel.Source, sel.SIM.Describe())
}

// selectSIM picks the SIM a room sends from: the room's own choice (override, matched by
// participant ID, else by number in case the profile came back with a new ID), else the
// conversation's default SIM, else the default SMS SIM.
func selectSIM(list []*simEntry, agentSIMs *phoneagent.SIMsEvent, override, overrideNumber, convDefault string) simSelection {
	if len(list) == 0 {
		// Settings not received yet: nothing to check against.
		wanted := override
		if wanted == "" {
			wanted = convDefault
		}
		return simSelection{WantedID: wanted, Source: simSourceConversation}
	}
	var sel simSelection
	if override != "" {
		sel.WantedID = override
		entry := findSIM(list, override)
		if entry == nil || !entry.Active {
			if byNumber := findSIMByNumber(list, overrideNumber); byNumber != nil && byNumber.Active {
				entry = byNumber
			}
		}
		if entry != nil && entry.Active {
			return simSelection{SIM: entry, Source: simSourceOverride, WantedID: override}
		}
		sel.Fallback = true
		sel.Wanted = findSIM(list, override)
		if sel.Wanted == nil {
			sel.Wanted = findSIMByNumber(list, overrideNumber)
		}
	}
	if convDefault != "" {
		entry := findSIM(list, convDefault)
		if entry != nil && entry.Active {
			sel.SIM = entry
			sel.Source = simSourceConversation
			if sel.WantedID == "" {
				sel.WantedID = convDefault
			}
			return sel
		}
		if sel.WantedID == "" {
			sel.WantedID = convDefault
			sel.Wanted = entry
			sel.Fallback = true
		}
	}
	sel.SIM = defaultSMSSIM(list, agentSIMs)
	sel.Source = simSourceDefault
	return sel
}

// parseSIMChoice resolves the argument of the sim command: a list index, or a unique
// case-insensitive match on the label, carrier or number.
func parseSIMChoice(list []*simEntry, arg string) (*simEntry, error) {
	arg = strings.TrimSpace(arg)
	if arg == "" {
		return nil, fmt.Errorf("no SIM given")
	}
	// Short numbers are list indices, longer ones phone numbers
	if n, err := strconv.Atoi(strings.TrimPrefix(arg, "#")); err == nil && len(arg) < 4 {
		for _, entry := range list {
			if entry.Index == n {
				return entry, nil
			}
		}
		return nil, fmt.Errorf("there's no SIM %d", n)
	}
	lower := strings.ToLower(arg)
	digits := strings.Map(func(r rune) rune {
		if r >= '0' && r <= '9' {
			return r
		}
		return -1
	}, arg)
	var exact, partial []*simEntry
	for _, entry := range list {
		names := []string{strings.ToLower(entry.Label), strings.ToLower(entry.Carrier)}
		if entry.Agent != nil {
			names = append(names, strings.ToLower(entry.Agent.Name), strings.ToLower(entry.Agent.Carrier))
		}
		switch {
		case slices.Contains(names, lower):
			exact = append(exact, entry)
		case len(digits) >= 4 && entry.Number != "" && strings.HasSuffix(entry.Number, digits):
			exact = append(exact, entry)
		case slices.ContainsFunc(names, func(name string) bool { return name != "" && strings.Contains(name, lower) }):
			partial = append(partial, entry)
		}
	}
	matches := exact
	if len(matches) == 0 {
		matches = partial
	}
	switch len(matches) {
	case 0:
		return nil, fmt.Errorf("no SIM matches %q", arg)
	case 1:
		return matches[0], nil
	default:
		return nil, fmt.Errorf("%q matches several SIMs, use the number from the list", arg)
	}
}

// formatSIMList renders the SIM list for the sim command. current is the room's SIM, if any.
func formatSIMList(list []*simEntry, current *simEntry) string {
	if len(list) == 0 {
		return "Google Messages hasn't reported any SIMs yet."
	}
	var b strings.Builder
	for _, entry := range list {
		fmt.Fprintf(&b, "%d. %s", entry.Index, entry.Describe())
		var flags []string
		if !entry.Active {
			flags = append(flags, "inactive")
		}
		if entry.Card.GetRCSChats().GetEnabled() {
			flags = append(flags, "RCS")
		}
		if current != nil && current.ParticipantID == entry.ParticipantID {
			flags = append(flags, "this room")
		}
		if len(flags) > 0 {
			fmt.Fprintf(&b, " [%s]", strings.Join(flags, ", "))
		}
		b.WriteByte('\n')
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// simTopic is the room topic showing the SIM a room sends from.
func simTopic(sel simSelection) string {
	if sel.SIM == nil {
		if sel.Fallback {
			return "SIM: none active"
		}
		return ""
	}
	topic := "SIM: " + sel.SIM.Describe()
	if sel.Fallback {
		topic += " (room's own SIM is inactive)"
	}
	return topic
}

// extractSIMFromIdentifier splits an optional "sim:<choice>" token off a start-chat identifier.
func extractSIMFromIdentifier(identifier string) (rest, simChoice string) {
	fields := strings.Fields(identifier)
	kept := fields[:0]
	for _, field := range fields {
		lower := strings.ToLower(field)
		if strings.HasPrefix(lower, "sim:") || strings.HasPrefix(lower, "sim=") {
			simChoice = field[4:]
			continue
		}
		kept = append(kept, field)
	}
	return strings.Join(kept, " "), simChoice
}
