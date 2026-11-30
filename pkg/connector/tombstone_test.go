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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func TestEveryTombstoneHasText(t *testing.T) {
	for value, name := range gmproto.MessageStatusType_name {
		status := gmproto.MessageStatusType(value)
		if !isTombstone(status) {
			continue
		}
		info, ok := tombstones[status]
		if assert.True(t, ok, "%s has no tombstone text", name) {
			assert.NotEmpty(t, info.Text, name)
			assert.LessOrEqual(t, strings.Count(info.Text, "%s"), 1, name)
		}
	}
	for status := range tombstones {
		assert.True(t, isTombstone(status), "%s is not a tombstone", status)
	}
}

func TestTombstoneText(t *testing.T) {
	assert.Equal(t, "Now texting via SMS/MMS", tombstoneText(gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT, "Alice"))
	assert.Equal(t, "Now chatting via RCS", tombstoneText(gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_RCS, ""))
	assert.Equal(t, "Messages are now end-to-end encrypted", tombstoneText(gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PROTOCOL_SWITCH_RCS_TO_E2EE, ""))
	assert.Equal(t, "Alice joined the conversation", tombstoneText(gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_JOINED, "Alice"))
	assert.Equal(t, "Someone left the conversation", tombstoneText(gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_LEFT, ""))
	assert.Equal(t, "100% Bob left the conversation", tombstoneText(gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_LEFT, "100% Bob"))
	assert.Equal(t, "Conversation event: unknown (299)", tombstoneText(299, ""))
	delete(tombstones, gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MLS)
	defer func() {
		tombstones[gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MLS] = tombstoneInfo{Text: "Messages are end-to-end encrypted", Protocol: true}
	}()
	assert.Equal(t, "Conversation event: mls", tombstoneText(gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MLS, ""))
}

func TestShouldBridgeTombstone(t *testing.T) {
	protocolSwitch := gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT
	joined := gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_JOINED
	identity := gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ACTIVE_SELF_IDENTITY_CHANGED
	unknown := gmproto.MessageStatusType(298)

	assert.True(t, shouldBridgeTombstone(TombstoneModeAll, protocolSwitch))
	assert.True(t, shouldBridgeTombstone(TombstoneModeAll, joined))
	assert.True(t, shouldBridgeTombstone(TombstoneModeAll, unknown))
	assert.True(t, shouldBridgeTombstone(TombstoneModeProtocol, protocolSwitch))
	assert.True(t, shouldBridgeTombstone(TombstoneModeProtocol, identity))
	assert.False(t, shouldBridgeTombstone(TombstoneModeProtocol, joined))
	assert.False(t, shouldBridgeTombstone(TombstoneModeProtocol, unknown))
	assert.False(t, shouldBridgeTombstone(TombstoneModeNone, protocolSwitch))

	// Only tombstones are ever ignored
	assert.False(t, shouldIgnoreStatus(TombstoneModeNone, gmproto.MessageStatusType_INCOMING_COMPLETE))
	assert.False(t, shouldIgnoreStatus(TombstoneModeNone, gmproto.MessageStatusType_MESSAGE_DELETED))
	assert.True(t, shouldIgnoreStatus(TombstoneModeNone, joined))
	assert.False(t, shouldIgnoreStatus(TombstoneModeAll, protocolSwitch))
}

func TestTombstoneFlags(t *testing.T) {
	for _, status := range []gmproto.MessageStatusType{
		gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_JOINED,
		gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_LEFT,
		gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PARTICIPANT_REMOVED_FROM_GROUP,
	} {
		assert.False(t, tombstones[status].FromParticipant, "%s would make the ghost join the room", status)
	}
	assert.True(t, tombstones[gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MISSED_VIDEO_CALL].FromParticipant)
	assert.True(t, tombstones[gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RBM_SIM_SWITCH].SIMChange)
	assert.True(t, tombstones[gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ACTIVE_SELF_IDENTITY_CHANGED].SIMChange)
}
