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
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-gmessages/pkg/connector/gmdb"
)

func TestDMDedupKey(t *testing.T) {
	assert.Equal(t, "+4366012345", dmDedupKey("+4366012345", "2", false))
	assert.Equal(t, "+4366012345|sim:2", dmDedupKey("+4366012345", "2", true))
	assert.Equal(t, "+4366012345", dmDedupKey("+4366012345", "", true))
	assert.Equal(t, "", dmDedupKey("", "2", true))
}

// With split_dms_by_sim, older conversation A moving onto newer conversation B's SIM must not take
// over B's row, or B's next sync would re-ID B's portal and tombstone A's room.
func TestDecideSplitDMDedup(t *testing.T) {
	const number = "+4366012345"
	rowA := &gmdb.DirectConversation{PhoneNumber: dmDedupKey(number, "2", true), PortalID: "a"}
	rowB := &gmdb.DirectConversation{PhoneNumber: dmDedupKey(number, "71", true), PortalID: "b"}
	sims := map[networkid.PortalID]string{"a": "71", "b": "71"}
	currentSIM := func(id networkid.PortalID) (string, bool) {
		sim, ok := sims[id]
		return sim, ok
	}

	// A syncs on B's SIM: both keep their rows
	assert.Equal(t, splitDMDedupKeepRows, decideSplitDMDedup(dmDedupKey(number, "71", true), rowB, rowA, currentSIM))
	// B syncs: its own row, nothing to do
	assert.Equal(t, splitDMDedupDefault, decideSplitDMDedup(dmDedupKey(number, "71", true), rowB, rowB, currentSIM))
	// A moves to a SIM no other conversation has: its row is re-keyed as before
	assert.Equal(t, splitDMDedupDefault, decideSplitDMDedup(dmDedupKey(number, "40", true), nil, rowA, currentSIM))

	// A new conversation C on A's old SIM must not take over A's room, as A has moved on
	assert.Equal(t, splitDMDedupNoRow, decideSplitDMDedup(dmDedupKey(number, "2", true), rowA, nil, currentSIM))
	// If the key's owner is still on that SIM, C is a new ID for the same thread (upstream re-ID)
	sims["a"] = "2"
	assert.Equal(t, splitDMDedupDefault, decideSplitDMDedup(dmDedupKey(number, "2", true), rowA, nil, currentSIM))
	delete(sims, "a")
	assert.Equal(t, splitDMDedupDefault, decideSplitDMDedup(dmDedupKey(number, "2", true), rowA, nil, currentSIM), "unknown SIM")

	// A real number change is handled like upstream
	other := &gmdb.DirectConversation{PhoneNumber: dmDedupKey("+4366099999", "2", true), PortalID: "a"}
	assert.Equal(t, splitDMDedupDefault, decideSplitDMDedup(dmDedupKey(number, "71", true), rowB, other, currentSIM))
}
