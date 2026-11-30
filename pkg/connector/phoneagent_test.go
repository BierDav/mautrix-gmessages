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
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

func TestPhoneStateFor(t *testing.T) {
	tests := []struct {
		state status.BridgeState
		want  string
		ok    bool
	}{
		{status.BridgeState{StateEvent: status.StateConnected}, phoneagent.StateConnected, true},
		{status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: GMPhoneNotResponding}, phoneagent.StatePhoneNotResponding, true},
		{status.BridgeState{StateEvent: status.StateBadCredentials, Error: GMBrowserInactive}, phoneagent.StateOtherBrowser, true},
		{status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: GMBrowserInactiveTimeout}, phoneagent.StateOtherBrowser, true},
		{status.BridgeState{StateEvent: status.StateBadCredentials, Error: GMLoggedOut401}, phoneagent.StateUnpaired, true},
		{status.BridgeState{StateEvent: status.StateBadCredentials, Error: GMNotLoggedInCanReauth}, phoneagent.StateUnpaired, true},
		{status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: GMListenError}, phoneagent.StateError, true},
		{status.BridgeState{StateEvent: status.StateUnknownError, Error: GMConnectionFailed}, phoneagent.StateError, true},
		{status.BridgeState{StateEvent: status.StateConnecting, Error: GMConnecting}, "", false},
		{status.BridgeState{}, "", false},
	}
	for _, test := range tests {
		got, _, ok := phoneStateFor(test.state)
		assert.Equal(t, test.ok, ok, "%+v", test.state)
		assert.Equal(t, test.want, got, "%+v", test.state)
	}
	_, detail, _ := phoneStateFor(status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: GMListenError, Message: "polling failed"})
	assert.Equal(t, "gm-listen-error: polling failed", detail)
}

func TestParticipantHashes(t *testing.T) {
	conv := &gmproto.Conversation{Participants: []*gmproto.Participant{
		{IsMe: true, IsVisible: true, ID: &gmproto.SmallInfo{Number: "+436602222222"}},
		{IsVisible: true, ID: &gmproto.SmallInfo{Number: "+43 664 3333333"}},
		{IsVisible: true, ID: &gmproto.SmallInfo{Number: "+436643333333"}},
		{IsVisible: false, ID: &gmproto.SmallInfo{Number: "+436644444444"}},
		{IsVisible: true, ID: &gmproto.SmallInfo{Number: ""}},
	}}
	hash := func(n string) string { return phoneagent.HashNumber(n, "43") }
	assert.Equal(t, []string{phoneagent.HashNumber("+436643333333", "")}, participantHashes(conv, hash))
}

func TestPreferConversationsOnSub(t *testing.T) {
	agent := &phoneagent.SIMsEvent{SIMs: []phoneagent.SIM{
		agentSIM(1, true, "+436602222222", "spusu", ""),
		agentSIM(7, true, "+436641111111", "A1", ""),
	}}
	list := buildSIMList(twoSIMs(), agent)
	a := &gmproto.Conversation{ConversationID: "a", DefaultOutgoingID: "2"}
	b := &gmproto.Conversation{ConversationID: "b", DefaultOutgoingID: "71"}
	assert.Equal(t, []*gmproto.Conversation{b}, preferConversationsOnSub([]*gmproto.Conversation{a, b}, list, 7))
	assert.Equal(t, []*gmproto.Conversation{a, b}, preferConversationsOnSub([]*gmproto.Conversation{a, b}, list, -1))
	assert.Equal(t, []*gmproto.Conversation{a, b}, preferConversationsOnSub([]*gmproto.Conversation{a, b}, list, 9))
	assert.Equal(t, []*gmproto.Conversation{a}, preferConversationsOnSub([]*gmproto.Conversation{a}, list, 7))
}
