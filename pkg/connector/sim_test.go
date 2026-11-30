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
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The SIM refresh, commands and phone agent callbacks read a portal's SIM fields while its event
// loop writes them (run with -race).
func TestPortalSIMStateConcurrentAccess(t *testing.T) {
	gc := &GMClient{Main: &GMConnector{}, Meta: &UserLoginMetadata{}}
	gc.Meta.SetSIMs(twoSIMs())
	meta := &PortalMetadata{OutgoingID: "71"}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			gc.updatePortalSIMMeta(meta, func(meta *PortalMetadata) bool {
				meta.SIMOverride = strconv.Itoa(i % 3)
				meta.SIMID, meta.SIMLabel, meta.SIMNoticeKey = "71", "A1", ""
				meta.OutgoingID = "71"
				return true
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			state := gc.portalSIMState(meta)
			sel := gc.selectStateSIM(state)
			portalSIMShown(state, sel)
			gc.selectPortalSIM(meta)
		}
	}()
	wg.Wait()
	assert.Equal(t, "71", gc.portalSIMState(meta).OutgoingID)
}
