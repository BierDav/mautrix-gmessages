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
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/bridgev2"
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

// Settings arriving after a reconnect, while the refresh loop of the earlier connection is still
// finishing after its context was cancelled, must still refresh the rooms.
func TestSIMRefreshAfterReconnect(t *testing.T) {
	gc := &GMClient{
		Main:      &GMConnector{br: &bridgev2.Bridge{BackgroundCtx: context.Background()}},
		UserLogin: &bridgev2.UserLogin{Log: zerolog.Nop()},
	}
	started := make(chan context.Context, 4)
	release := make(chan struct{})
	gc.simRefreshFunc = func(ctx context.Context) {
		started <- ctx
		<-release
	}
	gc.onSIMsChanged(context.Background())
	first := <-started

	// Disconnect while the refresh runs, then the first settings after connecting again
	gc.stopSIMRefresh()
	require.Error(t, first.Err())
	gc.onSIMsChanged(context.Background())
	close(release)

	select {
	case ctx := <-started:
		assert.NoError(t, ctx.Err(), "refreshes on a new context")
	case <-time.After(5 * time.Second):
		t.Fatal("the change after reconnecting was lost")
	}
	gc.stopSIMRefresh()
}

// A change before disconnecting isn't refreshed after the loop was stopped.
func TestSIMRefreshStopDropsPending(t *testing.T) {
	gc := &GMClient{
		Main:      &GMConnector{br: &bridgev2.Bridge{BackgroundCtx: context.Background()}},
		UserLogin: &bridgev2.UserLogin{Log: zerolog.Nop()},
	}
	started := make(chan context.Context, 4)
	release := make(chan struct{})
	gc.simRefreshFunc = func(ctx context.Context) {
		started <- ctx
		<-release
	}
	gc.onSIMsChanged(context.Background())
	<-started
	gc.onSIMsChanged(context.Background())
	gc.stopSIMRefresh()
	close(release)
	select {
	case <-started:
		t.Fatal("refreshed after stopping")
	case <-time.After(200 * time.Millisecond):
	}
	gc.simRefreshLock.Lock()
	defer gc.simRefreshLock.Unlock()
	assert.False(t, gc.simRefreshRunning)
}

// One room whose event loop is busy must not hold up the refresh of the others, and stopping the
// refresh must not wait for it.
func TestWaitBounded(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	start := time.Now()
	err := waitBounded(context.Background(), 50*time.Millisecond, func() { <-block })
	assert.ErrorIs(t, err, errSIMRoomUpdateTimeout)
	assert.Less(t, time.Since(start), 2*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	err = waitBounded(ctx, time.Hour, func() { <-block })
	assert.ErrorIs(t, err, context.Canceled)

	assert.NoError(t, waitBounded(context.Background(), time.Hour, func() {}))
}
