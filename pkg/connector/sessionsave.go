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
	"sync"
	"time"
)

// sessionSaveDelay coalesces bursts of cookie updates (Google may set cookies on many responses in a row)
// into one database write. It's a variable so that tests can shorten it.
var sessionSaveDelay = 5 * time.Second

// sessionSaver saves the login when libgm changes the credentials (new cookies, a refreshed token), so that a
// restart never resumes with stale credentials. Once stopped (on disconnect, logout and when the session is
// invalidated) it saves nothing until it's started again by Connect, and stop waits for a save in progress,
// so a late event can't write credentials back after the bridge dropped them.
type sessionSaver struct {
	lock    sync.Mutex
	timer   *time.Timer
	stopped bool
}

type saveFunc func(ctx context.Context, reason string)

// schedule saves after sessionSaveDelay unless a save is already scheduled.
func (s *sessionSaver) schedule(ctx context.Context, reason string, save saveFunc) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.stopped || s.timer != nil {
		return
	}
	var timer *time.Timer
	// The callback takes the lock first, so it can't run before timer is assigned below.
	timer = time.AfterFunc(sessionSaveDelay, func() {
		s.lock.Lock()
		defer s.lock.Unlock()
		if s.timer != timer {
			// Stopped (and flushed) in the meantime.
			return
		}
		s.timer = nil
		save(ctx, reason)
	})
	s.timer = timer
}

// saveNow saves at once unless the saver is stopped.
func (s *sessionSaver) saveNow(ctx context.Context, reason string, save saveFunc) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if !s.stopped {
		save(ctx, reason)
	}
}

// stop saves a scheduled save now and then stops saving until start.
func (s *sessionSaver) stop(save saveFunc) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.stopped {
		return
	}
	s.stopped = true
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
		save(context.Background(), "flush on disconnect")
	}
}

func (s *sessionSaver) start() {
	s.lock.Lock()
	s.stopped = false
	s.lock.Unlock()
}

// running reports whether the saver was started (or never stopped). It's false after the bridge disconnected
// the client, until something connects it through a path that starts the saver.
func (s *sessionSaver) running() bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	return !s.stopped
}

// startAfter runs connect and starts the saver if it succeeded. It's for paths that connect the libgm client
// without GMClient.Connect, such as logging in again over a session that was invalidated (which stopped the
// saver): without it, the credentials would never be saved again until the bridge restarts.
func (s *sessionSaver) startAfter(connect func() error) error {
	if err := connect(); err != nil {
		return err
	}
	s.start()
	return nil
}

// scheduleSessionSave saves the login (which holds the session's cookies and tokens) shortly.
func (gc *GMClient) scheduleSessionSave(reason string) {
	gc.sessionSave.schedule(gc.Main.br.BackgroundCtx, reason, gc.saveSession)
}

// saveSessionNow saves the login now, unless the client was disconnected.
func (gc *GMClient) saveSessionNow(ctx context.Context, reason string) {
	gc.sessionSave.saveNow(ctx, reason, gc.saveSession)
}

// stopSessionSave saves the login now if a save is pending, and saves nothing more until Connect.
func (gc *GMClient) stopSessionSave() {
	gc.sessionSave.stop(gc.saveSession)
}

func (gc *GMClient) saveSession(ctx context.Context, reason string) {
	log := gc.UserLogin.Log.With().Str("action", "save session").Str("reason", reason).Logger()
	if err := gc.UserLogin.Save(log.WithContext(ctx)); err != nil {
		log.Err(err).Msg("Failed to save session")
	} else {
		log.Debug().Msg("Saved session")
	}
}
