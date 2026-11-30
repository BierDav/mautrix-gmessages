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
	"unicode"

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
	// Active is false if Google Messages marks the SIM unusable (or gives no payload to send with)
	// or the agent reports the profile disabled.
	Active bool
	// Agent is the matching subscription from the phone agent, if any. Each subscription matches at
	// most one SIM.
	Agent *phoneagent.SIM
	// Uncertain is set when the agent's subscriptions can't be matched to Google's SIMs one-to-one
	// and the agent reports one of the candidates disabled: this SIM may be the disabled one even
	// though Google Messages lists it as active.
	Uncertain bool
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
	var googleActive int
	var anyPayload bool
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
		if entry.Active {
			googleActive++
		}
		anyPayload = anyPayload || data.GetSIMPayload() != nil
		list = append(list, entry)
	}
	if googleActive != 1 || anyPayload {
		// A SIM without payload can't be chosen when sending. Only when the phone has a single
		// usable SIM and Google gives no payload for any (e.g. single-SIM phones) the bridge
		// sends without one, like upstream does.
		for _, entry := range list {
			entry.Active = entry.Active && entry.Card.GetSIMData().GetSIMPayload() != nil
		}
	}
	slices.SortFunc(list, func(a, b *simEntry) int {
		return cmp.Or(
			cmp.Compare(a.Card.GetSIMData().GetSIMPayload().GetSIMNumber(), b.Card.GetSIMData().GetSIMPayload().GetSIMNumber()),
			cmp.Compare(len(a.ParticipantID), len(b.ParticipantID)),
			strings.Compare(a.ParticipantID, b.ParticipantID),
		)
	})
	if agentSIMs != nil {
		matchAgentSIMs(list, agentSIMs.SIMs)
	}
	for i, entry := range list {
		entry.Index = i + 1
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

func agentSIMHasCarrier(sim *phoneagent.SIM, carrier string) bool {
	return strings.EqualFold(sim.Carrier, carrier) || strings.EqualFold(sim.Name, carrier)
}

// carrierPrefixMatch says whether one carrier name starts with the other as a whole word, ignoring
// case, like "spusu" and "spusu mobile".
func carrierPrefixMatch(a, b string) bool {
	a, b = strings.ToLower(strings.TrimSpace(a)), strings.ToLower(strings.TrimSpace(b))
	if a == "" || b == "" {
		return false
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	if !strings.HasPrefix(b, a) {
		return false
	}
	if len(b) == len(a) {
		return true
	}
	next := rune(b[len(a)])
	return !unicode.IsLetter(next) && !unicode.IsDigit(next)
}

// agentSIMHasCarrierPrefix is agentSIMHasCarrier tolerating a suffix on either side.
func agentSIMHasCarrierPrefix(sim *phoneagent.SIM, carrier string) bool {
	return carrierPrefixMatch(sim.Carrier, carrier) || carrierPrefixMatch(sim.Name, carrier)
}

// matchAgentSIMs pairs Google's SIMs with the agent's subscriptions, each subscription with at most
// one SIM: by number first, then by carrier (or display name) where that's unambiguous. When
// several of Google's SIMs share a carrier, carrier names can't tell them apart: they stay
// unmatched (Google's own active state counts), and if the agent reports fewer of that carrier's
// subscriptions active than Google lists SIMs as active, those SIMs are marked Uncertain. Carrier
// names that only agree up to a suffix ("spusu" and "spusu mobile") match only if no subscription
// has the exact name and exactly one has the prefix.
func matchAgentSIMs(list []*simEntry, agentSIMs []phoneagent.SIM) {
	used := make([]bool, len(agentSIMs))
	for _, entry := range list {
		if entry.Number == "" {
			continue
		}
		for i := range agentSIMs {
			if num, ok := phoneagent.NormalizeE164(agentSIMs[i].GetNumber(), ""); !used[i] && ok && num == entry.Number {
				entry.Agent = &agentSIMs[i]
				used[i] = true
				break
			}
		}
	}
	var carriers []string
	groups := make(map[string][]*simEntry)
	for _, entry := range list {
		if entry.Agent != nil || entry.Carrier == "" {
			continue
		}
		key := strings.ToLower(entry.Carrier)
		if _, ok := groups[key]; !ok {
			carriers = append(carriers, key)
		}
		groups[key] = append(groups[key], entry)
	}
	candidatesFor := func(carrier string, matches func(*phoneagent.SIM, string) bool) (candidates, activeCandidates []int) {
		for i := range agentSIMs {
			if !used[i] && matches(&agentSIMs[i], carrier) {
				candidates = append(candidates, i)
				if agentSIMs[i].Active {
					activeCandidates = append(activeCandidates, i)
				}
			}
		}
		return
	}
	markUncertain := func(entries []*simEntry, activeCandidates []int) {
		var googleActive []*simEntry
		for _, entry := range entries {
			if entry.Active {
				googleActive = append(googleActive, entry)
			}
		}
		if len(activeCandidates) < len(googleActive) {
			for _, entry := range googleActive {
				entry.Uncertain = true
			}
		}
	}
	// Exact carrier names first, for all carriers, so a rough match can't take a subscription
	// another SIM has the exact name of
	var roughCarriers []string
	for _, carrier := range carriers {
		entries := groups[carrier]
		candidates, activeCandidates := candidatesFor(carrier, agentSIMHasCarrier)
		match := -1
		switch {
		case len(candidates) == 0:
			roughCarriers = append(roughCarriers, carrier)
			continue
		case len(entries) > 1:
		case len(candidates) == 1:
			match = candidates[0]
		case len(activeCandidates) == 1 && entries[0].Active:
			// Google lists one active SIM of this carrier, and the agent one active profile
			match = activeCandidates[0]
		}
		if match >= 0 {
			entries[0].Agent = &agentSIMs[match]
			used[match] = true
		} else {
			markUncertain(entries, activeCandidates)
		}
	}
	// Then names that agree up to a suffix, only where that's unambiguous both ways: one SIM of
	// the carrier, one subscription, and no other unmatched carrier that subscription would fit
	for _, carrier := range roughCarriers {
		entries := groups[carrier]
		candidates, activeCandidates := candidatesFor(carrier, agentSIMHasCarrierPrefix)
		if len(candidates) == 0 {
			continue
		}
		if len(entries) == 1 && len(candidates) == 1 && !slices.ContainsFunc(roughCarriers, func(other string) bool {
			return other != carrier && agentSIMHasCarrierPrefix(&agentSIMs[candidates[0]], other)
		}) {
			entries[0].Agent = &agentSIMs[candidates[0]]
			used[candidates[0]] = true
		} else {
			markUncertain(entries, activeCandidates)
		}
	}
}

// noUsableSIM says whether no SIM in the list can be sent from.
func noUsableSIM(list []*simEntry) bool {
	return !slices.ContainsFunc(list, func(entry *simEntry) bool { return entry.Active })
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
// subscription as reported by the agent, else the first active SIM. It never picks an Uncertain
// SIM. If the agent's default SMS subscription can't be matched to one of Google's SIMs, it is
// the only active Google SIM left unmatched, provided that SIM isn't Uncertain and the default is
// the only active subscription left unmatched; otherwise it doesn't guess. It returns nil (and
// whether that's because of ambiguity) if there's no SIM it can pick.
func defaultSMSSIM(list []*simEntry, agentSIMs *phoneagent.SIMsEvent) (sim *simEntry, ambiguous bool) {
	if def := agentSIMs.DefaultSMSSIM(); def != nil && def.Active {
		idx := slices.IndexFunc(list, func(entry *simEntry) bool { return entry.Agent != nil && entry.Agent.Sub == def.Sub })
		if idx >= 0 && list[idx].Active && !list[idx].Uncertain {
			return list[idx], false
		} else if idx < 0 {
			var unmatched []*simEntry
			for _, entry := range list {
				if entry.Active && entry.Agent == nil {
					unmatched = append(unmatched, entry)
				}
			}
			if len(unmatched) == 1 && !unmatched[0].Uncertain && unmatchedActiveSubs(list, agentSIMs) == 1 {
				// One SIM on each side that couldn't be matched: they're the same one
				return unmatched[0], false
			} else if len(unmatched) > 0 {
				// The phone's default SMS SIM is active, and one of Google's SIMs that couldn't
				// be matched may be it: don't send from another one instead
				return nil, true
			}
		}
	}
	for _, entry := range list {
		if entry.Active && !entry.Uncertain {
			return entry, false
		}
	}
	return nil, slices.ContainsFunc(list, func(entry *simEntry) bool { return entry.Active && entry.Uncertain })
}

// unmatchedActiveSubs counts the agent's active subscriptions that no SIM in the list matched.
func unmatchedActiveSubs(list []*simEntry, agentSIMs *phoneagent.SIMsEvent) int {
	var count int
	for _, sim := range agentSIMs.SIMs {
		if sim.Active && !slices.ContainsFunc(list, func(entry *simEntry) bool { return entry.Agent != nil && entry.Agent.Sub == sim.Sub }) {
			count++
		}
	}
	return count
}

type simSource string

const (
	simSourceOverride     simSource = "room setting"
	simSourceConversation simSource = "conversation default"
	simSourceDefault      simSource = "default SMS SIM"
)

// simSelection is the SIM a room sends from and why.
type simSelection struct {
	// SIM is nil if no SIM can be used. If NoSIM isn't set either, no SIM is known at all, in which
	// case the bridge sends like upstream does.
	SIM    *simEntry
	Source simSource
	// NoSIM is set when SIMs are known but none can be used: sending must fail.
	NoSIM bool
	// Ambiguous is set with NoSIM when there may be a usable SIM, but the bridge can't tell which
	// of Google's SIMs it is.
	Ambiguous bool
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

// NoticeKey identifies what the room was told about its SIM (a fallback, or that its SIM is
// uncertain), so it's told only once. It's empty when there's nothing to tell.
func (sel simSelection) NoticeKey() string {
	switch {
	case sel.Fallback && sel.Ambiguous:
		return fmt.Sprintf("%s>?", sel.WantedID)
	case sel.Fallback:
		return fmt.Sprintf("%s>%s", sel.WantedID, sel.ParticipantID())
	case sel.SIM != nil && sel.SIM.Uncertain:
		return "uncertain:" + sel.SIM.ParticipantID
	default:
		return ""
	}
}

// Notice is the room notice for the selection's NoticeKey.
func (sel simSelection) Notice() string {
	if sel.Fallback {
		return sel.FallbackReason()
	} else if sel.SIM != nil && sel.SIM.Uncertain {
		return fmt.Sprintf(
			"The phone reports a %s SIM disabled, and Google Messages' SIM list doesn't say which of its %s SIMs that is. "+
				"Messages are still sent from this room's SIM, %s, as Google Messages lists it as active. "+
				"If they fail, choose another SIM with the sim command.",
			sel.SIM.Carrier, sel.SIM.Carrier, sel.SIM.Describe(),
		)
	}
	return ""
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
	if sel.SIM == nil && sel.Ambiguous {
		return wanted + ". The phone's SIM report doesn't say which of Google Messages' SIMs is active, so the bridge " +
			"doesn't guess another SIM to send from: messages fail until you choose a SIM with the sim command."
	} else if sel.SIM == nil {
		return wanted + ", and no other SIM is active. Messages can't be sent until a SIM is active again."
	}
	return fmt.Sprintf("%s, so messages are sent from the %s, %s.", wanted, sel.Source, sel.SIM.Describe())
}

// SendError explains why a message can't be sent when NoSIM is set.
func (sel simSelection) SendError() string {
	switch {
	case sel.Fallback:
		return sel.FallbackReason()
	case sel.Ambiguous:
		return "The phone's SIM report doesn't say which of Google Messages' SIMs is active, so the bridge doesn't " +
			"guess one: choose a SIM for this room with the sim command."
	default:
		return "No SIM is active on the phone, so the message can't be sent."
	}
}

// selectSIM picks the SIM a room sends from: the room's own choice (override, matched by
// participant ID, else by number in case the profile came back with a new ID), else the
// conversation's default SIM, else the default SMS SIM. The room's own SIM is used if Google
// Messages lists it as active even when it's Uncertain, but another one is only picked when it's
// certain to be active.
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
		if entry != nil && entry.Active && (!sel.Fallback || !entry.Uncertain) {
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
	sel.SIM, sel.Ambiguous = defaultSMSSIM(list, agentSIMs)
	sel.Source = simSourceDefault
	sel.NoSIM = sel.SIM == nil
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
		if sel.NoSIM {
			return "SIM: none usable"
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
