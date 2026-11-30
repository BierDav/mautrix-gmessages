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
	"time"
)

// sessionSaveDelay coalesces bursts of cookie updates (Google may set cookies on many responses in a row)
// into one database write.
const sessionSaveDelay = 5 * time.Second

// scheduleSessionSave saves the login (which holds the session's cookies and tokens) shortly, so that a
// restart never resumes with stale credentials.
func (gc *GMClient) scheduleSessionSave(reason string) {
	if !gc.sessionSavePending.CompareAndSwap(false, true) {
		return
	}
	time.AfterFunc(sessionSaveDelay, func() {
		// Clear the flag first, so that an update arriving during the save schedules another one.
		if gc.sessionSavePending.Swap(false) {
			gc.saveSession(gc.Main.br.BackgroundCtx, reason)
		}
	})
}

// flushSessionSave saves the login now if a save is pending.
func (gc *GMClient) flushSessionSave() {
	if gc.sessionSavePending.Swap(false) {
		gc.saveSession(context.Background(), "flush on disconnect")
	}
}

func (gc *GMClient) saveSession(ctx context.Context, reason string) {
	log := gc.UserLogin.Log.With().Str("action", "save session").Str("reason", reason).Logger()
	if err := gc.UserLogin.Save(log.WithContext(ctx)); err != nil {
		log.Err(err).Msg("Failed to save session")
	} else {
		log.Debug().Msg("Saved session")
	}
}
