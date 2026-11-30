// mautrix-gmessages - A Matrix-Google Messages puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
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
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// Automatic reactivation after the bridge stopped being the active Google Messages web session (the user
// opened Messages in a browser, or another bridge instance took the session). Each takeover that follows a
// reactivation within reactivateStableAfter doubles the wait, and after reactivateMaxTakeovers such takeovers
// in a row the bridge stops and waits for the set-active command. That way two bridge instances on the same
// account can't take the session from each other forever.
const (
	reactivateDelay           = 30 * time.Second
	reactivateAggressiveDelay = 5 * time.Second
	reactivateMaxDelay        = 1 * time.Hour
	reactivateStableAfter     = 1 * time.Hour
	reactivateMaxTakeovers    = 8
)

type reactivator struct {
	lock            sync.Mutex
	takeovers       int
	lastReactivated time.Time
	gaveUp          bool
	timer           *time.Timer
}

// next registers a takeover at now and returns how long to wait before reactivating, or ok=false if the
// session was taken over too often in a row and the bridge should wait for set-active.
func (r *reactivator) next(now time.Time, initial time.Duration) (delay time.Duration, takeover int, ok bool) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if !r.lastReactivated.IsZero() && now.Sub(r.lastReactivated) >= reactivateStableAfter {
		// The bridge stayed active for a while, so this is a new takeover, not ping-pong.
		r.takeovers = 0
		r.gaveUp = false
	}
	if r.gaveUp || r.takeovers >= reactivateMaxTakeovers {
		r.gaveUp = true
		return 0, r.takeovers, false
	}
	delay = initial
	for i := 0; i < r.takeovers && delay < reactivateMaxDelay; i++ {
		delay *= 2
	}
	delay = min(delay, reactivateMaxDelay)
	r.takeovers++
	return delay, r.takeovers, true
}

// reactivated records that the bridge made itself the active session at now.
func (r *reactivator) reactivated(now time.Time) {
	r.lock.Lock()
	r.lastReactivated = now
	r.lock.Unlock()
}

// reset forgets previous takeovers, e.g. after the user ran set-active.
func (r *reactivator) reset() {
	r.lock.Lock()
	r.takeovers = 0
	r.gaveUp = false
	r.lastReactivated = time.Time{}
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
	r.lock.Unlock()
}

func (r *reactivator) hasGivenUp() bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.gaveUp
}

func (r *reactivator) schedule(delay time.Duration, fn func()) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.timer != nil {
		r.timer.Stop()
	}
	r.timer = time.AfterFunc(delay, fn)
}

func (r *reactivator) stop() {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

// scheduleReactivate is called when the bridge stopped being the active session and auto_reactivate is on.
func (gc *GMClient) scheduleReactivate() {
	log := gc.UserLogin.Log.With().Str("action", "auto reactivate").Logger()
	initial := reactivateDelay
	if gc.Main.Config.AggressiveReconnect {
		initial = reactivateAggressiveDelay
	}
	delay, takeover, ok := gc.reactivate.next(time.Now(), initial)
	if !ok {
		log.Warn().
			Int("takeovers", takeover).
			Msg("Bridge session was taken over too often in a row, not reactivating automatically until set-active is used")
		return
	}
	log.Info().
		Stringer("delay", delay).
		Int("takeover", takeover).
		Msg("Bridge session became inactive, reactivating after delay")
	gc.reactivate.schedule(delay, func() { gc.autoReactivate(log) })
}

func (gc *GMClient) autoReactivate(log zerolog.Logger) {
	cli := gc.Client
	if gc.browserInactiveType == "" {
		log.Info().Msg("Bridge session became active on its own, not reactivating")
		return
	} else if cli == nil {
		return
	}
	log.Info().Msg("Reactivating bridge session")
	if err := cli.SetActiveSession(log.WithContext(gc.Main.br.BackgroundCtx)); err != nil {
		log.Warn().Err(err).Msg("Failed to reactivate bridge session, trying again later")
		// Counts as another takeover, so failures are bounded the same way.
		gc.scheduleReactivate()
		return
	}
	gc.reactivate.reactivated(time.Now())
}

var cmdSetActive = &commands.FullHandler{
	Func: fnSetActive,
	Name: "set-active",
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionAuth,
		Description: "Make the bridge the active Google Messages web session again, e.g. after Messages was opened in another browser.",
		Args:        "[_login ID_]",
	},
	RequiresLogin: true,
	NetworkAPI:    commands.NetworkAPIImplements[*GMClient],
}

func fnSetActive(ce *commands.Event) {
	login := ce.User.GetDefaultLogin()
	if len(ce.Args) > 0 {
		login = ce.Bridge.GetCachedUserLoginByID(networkid.UserLoginID(strings.TrimSpace(ce.Args[0])))
		if login == nil || login.UserMXID != ce.User.MXID {
			ce.Reply("Login `%s` not found", ce.Args[0])
			return
		}
	}
	gc, ok := login.Client.(*GMClient)
	if !ok || gc.Client == nil {
		ce.Reply("You're not logged in to Google Messages")
		return
	}
	gc.reactivate.reset()
	ctx := ce.Log.WithContext(ce.Ctx)
	if !gc.Client.IsConnected() {
		// Reconnecting sets the session active once the connection is up.
		if err := gc.Client.Reconnect(context.WithoutCancel(ctx)); err != nil {
			ce.Reply("Failed to reconnect: %v", err)
			return
		}
		ce.Reply("Reconnecting to Google Messages and making the bridge the active session")
		return
	}
	if err := gc.Client.SetActiveSession(ctx); err != nil {
		ce.Reply("Failed to make the bridge the active session: %v", err)
		return
	}
	ce.Reply("Asked Google Messages to make the bridge the active session again")
}

func (gc *GMConnector) registerCommands(br *bridgev2.Bridge) {
	if proc, ok := br.Commands.(*commands.Processor); ok {
		proc.AddHandlers(cmdSetActive)
	}
}
