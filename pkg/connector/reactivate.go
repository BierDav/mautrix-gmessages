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
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// Automatic reactivation after the bridge stopped being the active Google Messages web session (the user
// opened Messages in a browser, or another bridge instance took the session). Each attempt to take the
// session back waits twice as long as the one before, and after reactivateMaxAttempts attempts in a row the
// bridge stops and waits for the set-active command. That way two bridge instances on the same account can't
// take the session from each other forever, and failing requests are bounded the same way. The count starts
// over only for a takeover that comes reactivateStableAfter after a successful reactivation.
const (
	reactivateDelay           = 30 * time.Second
	reactivateAggressiveDelay = 5 * time.Second
	reactivateMaxDelay        = 1 * time.Hour
	reactivateStableAfter     = 1 * time.Hour
	reactivateMaxAttempts     = 8
)

type reactivateResult int

const (
	reactivateScheduled reactivateResult = iota
	// reactivatePending: an attempt is already scheduled or running, so a repeated alert changes nothing.
	reactivatePending
	// reactivateGaveUp: too many attempts in a row, waiting for set-active.
	reactivateGaveUp
	// reactivateStopped: the client was disconnected since the attempt started.
	reactivateStopped
)

type reactivator struct {
	lock     sync.Mutex
	attempts int
	// lastReactivated is when the last successful attempt made the bridge active, zero if the last attempt
	// failed.
	lastReactivated time.Time
	gaveUp          bool
	// pending is set from scheduling an attempt until it succeeds, gives up or is stopped.
	pending bool
	// gen changes on stop and reset, which invalidates attempts in flight.
	gen   uint64
	timer *time.Timer
}

// takeover registers that the session was taken over at now. If an attempt should be made, it returns
// reactivateScheduled, the delay before the attempt, its number, and the generation to pass to arm,
// succeeded and failed.
func (r *reactivator) takeover(now time.Time, initial time.Duration) (delay time.Duration, attempt int, gen uint64, res reactivateResult) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.pending {
		return 0, r.attempts, r.gen, reactivatePending
	}
	if !r.lastReactivated.IsZero() && now.Sub(r.lastReactivated) >= reactivateStableAfter {
		// The bridge stayed active for a while, so this is a new takeover, not ping-pong.
		r.attempts = 0
		r.gaveUp = false
	}
	delay, res = r.nextAttemptLocked(initial)
	return delay, r.attempts, r.gen, res
}

// failed registers that the attempt of generation gen failed, and returns the delay before the next one.
func (r *reactivator) failed(gen uint64, initial time.Duration) (delay time.Duration, attempt int, res reactivateResult) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if gen != r.gen {
		return 0, r.attempts, reactivateStopped
	}
	r.lastReactivated = time.Time{}
	delay, res = r.nextAttemptLocked(initial)
	return delay, r.attempts, res
}

func (r *reactivator) nextAttemptLocked(initial time.Duration) (time.Duration, reactivateResult) {
	if r.gaveUp || r.attempts >= reactivateMaxAttempts {
		r.gaveUp = true
		r.pending = false
		return 0, reactivateGaveUp
	}
	delay := initial
	for i := 0; i < r.attempts && delay < reactivateMaxDelay; i++ {
		delay *= 2
	}
	r.attempts++
	r.pending = true
	return min(delay, reactivateMaxDelay), reactivateScheduled
}

// arm runs fn after delay unless the reactivator was stopped since gen. It returns whether it did.
func (r *reactivator) arm(gen uint64, delay time.Duration, fn func()) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	if gen != r.gen {
		return false
	}
	if r.timer != nil {
		r.timer.Stop()
	}
	r.timer = time.AfterFunc(delay, fn)
	return true
}

// succeeded records that the attempt of generation gen made the bridge the active session at now.
func (r *reactivator) succeeded(gen uint64, now time.Time) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if gen == r.gen {
		r.lastReactivated = now
		r.pending = false
	}
}

// settled records that the attempt of generation gen wasn't needed (the bridge became active on its own).
func (r *reactivator) settled(gen uint64) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if gen == r.gen {
		r.pending = false
	}
}

// reset forgets previous attempts, e.g. after the user ran set-active.
func (r *reactivator) reset() {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.stopLocked()
	r.attempts = 0
	r.gaveUp = false
	r.lastReactivated = time.Time{}
}

// stop cancels a scheduled attempt and makes an attempt in flight forget its result, e.g. on disconnect.
func (r *reactivator) stop() {
	r.lock.Lock()
	defer r.lock.Unlock()
	r.stopLocked()
}

func (r *reactivator) stopLocked() {
	r.gen++
	r.pending = false
	if r.timer != nil {
		r.timer.Stop()
		r.timer = nil
	}
}

// current reports whether an attempt of generation gen is still wanted, i.e. the reactivator wasn't stopped.
func (r *reactivator) current(gen uint64) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return gen == r.gen
}

func (r *reactivator) hasGivenUp() bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	return r.gaveUp
}

func (gc *GMClient) reactivateInitialDelay() time.Duration {
	if gc.Main.Config.AggressiveReconnect {
		return reactivateAggressiveDelay
	}
	return reactivateDelay
}

// scheduleReactivate is called when the bridge stopped being the active session and auto_reactivate is on.
func (gc *GMClient) scheduleReactivate() {
	log := gc.UserLogin.Log.With().Str("action", "auto reactivate").Logger()
	delay, attempt, gen, res := gc.reactivate.takeover(time.Now(), gc.reactivateInitialDelay())
	gc.armReactivate(log, gen, delay, attempt, res)
}

func (gc *GMClient) armReactivate(log zerolog.Logger, gen uint64, delay time.Duration, attempt int, res reactivateResult) {
	switch res {
	case reactivatePending:
		log.Debug().Int("attempt", attempt).Msg("Bridge session became inactive again, reactivation already scheduled")
	case reactivateGaveUp:
		log.Warn().
			Int("attempts", attempt).
			Msg("Bridge session was taken over too often in a row, not reactivating automatically until set-active is used")
		// FillBridgeState reports bad credentials once given up; tell Matrix and the phone now.
		gc.sendConnectedIfChanged()
	case reactivateStopped:
		log.Debug().Msg("Client was disconnected, not reactivating")
	case reactivateScheduled:
		log.Info().
			Stringer("delay", delay).
			Int("attempt", attempt).
			Msg("Bridge session became inactive, reactivating after delay")
		if !gc.reactivate.arm(gen, delay, func() { gc.autoReactivate(log, gen) }) {
			log.Debug().Msg("Client was disconnected, not reactivating")
		}
	}
}

func (gc *GMClient) autoReactivate(log zerolog.Logger, gen uint64) {
	cli, ctx := gc.Client, gc.sessionContext()
	if !gc.reactivate.current(gen) || ctx.Err() != nil {
		log.Debug().Msg("Client was disconnected, not reactivating")
		return
	} else if gc.browserInactiveType == "" {
		log.Info().Msg("Bridge session became active on its own, not reactivating")
		gc.reactivate.settled(gen)
		return
	} else if cli == nil {
		gc.reactivate.settled(gen)
		return
	}
	log.Info().Msg("Reactivating bridge session")
	if err := cli.SetActiveSession(log.WithContext(ctx)); err != nil {
		log.Warn().Err(err).Msg("Failed to reactivate bridge session, trying again later")
		// Counts as another attempt, so failures are bounded the same way.
		delay, attempt, res := gc.reactivate.failed(gen, gc.reactivateInitialDelay())
		gc.armReactivate(log, gen, delay, attempt, res)
		return
	}
	gc.reactivate.succeeded(gen, time.Now())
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
		if !gc.IsLoggedIn() {
			ce.Reply("You're not logged in to Google Messages, log in again to reconnect")
			return
		}
		// Reconnecting sets the session active once the connection is up.
		if !gc.sessionSave.running() {
			// The bridge disconnected the client, so connect it like at startup, which also resumes saving
			// the credentials.
			gc.reconnect(context.WithoutCancel(ctx))
		} else if err := gc.Client.Reconnect(context.WithoutCancel(ctx)); err != nil {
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
