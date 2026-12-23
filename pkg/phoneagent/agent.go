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

package phoneagent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/random"
)

type Config struct {
	NtfyURL            string
	ReadTopic          string
	WriteTopic         string
	Token              string
	Phone              string
	DefaultCountryCode string
}

// Handlers are called from the agent's goroutines when the phone reports something.
// Any of them may be nil.
type Handlers struct {
	// OnSIMs is called with the newest SIM list.
	OnSIMs func(ctx context.Context, evt *SIMsEvent)
	// OnHealth is called with every health report.
	OnHealth func(ctx context.Context, evt *HealthEvent, warningsChanged bool)
	// OnMissed is called for an SMS/MMS that no message from Google Messages matched within MissedAfter.
	OnMissed func(ctx context.Context, evt *SMSEvent)
	// OnMatched is called when an SMS event arrives after the message it matches. When the message
	// arrives after the event, AddSeen returns the event instead.
	OnMatched func(ctx context.Context, evt *SMSEvent, msg *SeenMessage)
}

const (
	// initialSince is how far back the first subscription reads: the phone sends sims daily.
	initialSince     = "25h"
	pingInterval     = 1 * time.Hour
	missedCheckEvery = 15 * time.Second
	maxReconnectWait = 2 * time.Minute
)

// Agent links the bridge with the phone agent over ntfy.
type Agent struct {
	cfg      Config
	ntfy     *Ntfy
	log      zerolog.Logger
	handlers Handlers
	Matcher  *Matcher

	startedAt time.Time

	lock           sync.RWMutex
	sims           *SIMsEvent
	health         *HealthEvent
	healthWarnings []string
	lastMessageAt  time.Time
	lastPongAt     time.Time
	lastPingID     string
	streamUp       bool
	lastState      string
	lastDetail     string

	publishLock sync.Mutex
}

func New(cfg Config, httpClient *http.Client, log zerolog.Logger, handlers Handlers) *Agent {
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	return &Agent{
		cfg:       cfg,
		ntfy:      &Ntfy{BaseURL: cfg.NtfyURL, Token: cfg.Token, HTTP: httpClient},
		log:       log,
		handlers:  handlers,
		Matcher:   NewMatcher(),
		startedAt: time.Now(),
	}
}

// DefaultCountryCode returns the configured country code for HashNumber.
func (a *Agent) DefaultCountryCode() string {
	return a.cfg.DefaultCountryCode
}

// HashNumber hashes a number like the phone does.
func (a *Agent) HashNumber(number string) string {
	return HashNumber(number, a.cfg.DefaultCountryCode)
}

// Run reads the phone's topic, checks for missed messages and pings the phone until ctx is done.
func (a *Agent) Run(ctx context.Context) {
	ctx = a.log.WithContext(ctx)
	go a.missedLoop(ctx)
	go a.pingLoop(ctx)
	a.subscribeLoop(ctx)
}

func (a *Agent) subscribeLoop(ctx context.Context) {
	since := initialSince
	wait := time.Second
	for ctx.Err() == nil {
		start := time.Now()
		a.log.Debug().Str("since", since).Msg("Subscribing to phone agent topic")
		lastID, err := a.ntfy.Subscribe(ctx, a.cfg.ReadTopic, since, func(msg *NtfyMessage) {
			a.setStreamUp(true)
			a.handleMessage(ctx, msg)
		})
		a.setStreamUp(false)
		if lastID != "" {
			since = lastID
		} else if since == initialSince && time.Since(start) > time.Minute {
			// The stream was open without messages, so nothing older is missing.
			since = strconv.FormatInt(start.Add(-time.Minute).Unix(), 10)
		}
		if ctx.Err() != nil {
			return
		}
		if time.Since(start) > 5*time.Minute {
			wait = time.Second
		}
		a.log.Warn().Err(err).Dur("retry_in", wait).Msg("Phone agent stream ended, reconnecting")
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
		wait = min(wait*2, maxReconnectWait)
	}
}

func (a *Agent) setStreamUp(up bool) {
	a.lock.Lock()
	a.streamUp = up
	a.lock.Unlock()
}

func (a *Agent) handleMessage(ctx context.Context, msg *NtfyMessage) {
	log := a.log.With().Str("ntfy_id", msg.ID).Logger()
	parsed, err := Parse([]byte(msg.Message), a.cfg.Phone)
	if errors.Is(err, ErrUnknownType) || errors.Is(err, ErrWrongPhone) || errors.Is(err, ErrWrongVersion) {
		log.Debug().Err(err).Msg("Ignoring phone agent message")
		return
	} else if err != nil {
		log.Warn().Err(err).Msg("Failed to parse phone agent message")
		return
	}
	a.lock.Lock()
	a.lastMessageAt = time.Now()
	a.lock.Unlock()
	switch evt := parsed.(type) {
	case *SIMsEvent:
		a.lock.Lock()
		if a.sims != nil && a.sims.Time > evt.Time {
			a.lock.Unlock()
			return
		}
		a.sims = evt
		a.lock.Unlock()
		log.Info().Any("sims", evt).Msg("Phone reported SIMs")
		if a.handlers.OnSIMs != nil {
			a.handlers.OnSIMs(ctx, evt)
		}
	case *HealthEvent:
		warnings := evt.Warnings()
		a.lock.Lock()
		if a.health != nil && a.health.Time > evt.Time {
			a.lock.Unlock()
			return
		}
		a.health = evt
		changed := !slices.Equal(warnings, a.healthWarnings)
		a.healthWarnings = warnings
		a.lock.Unlock()
		if len(warnings) > 0 {
			log.Warn().Strs("warnings", warnings).Any("health", evt).Msg("Phone reported unhealthy Google Messages")
		} else {
			log.Debug().Any("health", evt).Msg("Phone reported health")
		}
		if a.handlers.OnHealth != nil {
			a.handlers.OnHealth(ctx, evt, changed)
		}
	case *SMSEvent:
		if evt.AtTime().Before(a.startedAt.Add(-MatchTolerance)) {
			// Catching up: the bridge backfills what it missed while it was down
			return
		}
		pending, matched := a.Matcher.AddSMS(evt, time.Now())
		if pending {
			log.Debug().
				Str("dir", evt.Dir).
				Str("kind", evt.Kind).
				Int("sub", evt.Sub).
				Int64("at", evt.At).
				Msg("Waiting for message from Google Messages matching SMS event")
		} else if matched != nil && a.handlers.OnMatched != nil {
			a.handlers.OnMatched(ctx, evt, matched)
		}
	case *PongEvent:
		a.lock.Lock()
		a.lastPongAt = time.Now()
		a.lock.Unlock()
		log.Debug().Str("ping_id", evt.ID).Msg("Phone answered ping")
	}
}

func (a *Agent) missedLoop(ctx context.Context) {
	ticker := time.NewTicker(missedCheckEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, evt := range a.Matcher.TakeMissed(time.Now()) {
			a.log.Warn().
				Str("dir", evt.Dir).
				Str("kind", evt.Kind).
				Int("sub", evt.Sub).
				Int64("at", evt.At).
				Strs("addrs", evt.Addrs).
				Msg("No message from Google Messages matched an SMS the phone reported")
			if a.handlers.OnMissed != nil {
				a.handlers.OnMissed(ctx, evt)
			}
		}
	}
}

func (a *Agent) pingLoop(ctx context.Context) {
	// Give the subscription a moment to open so the pong isn't missed
	select {
	case <-time.After(10 * time.Second):
	case <-ctx.Done():
		return
	}
	for {
		a.Ping(ctx)
		select {
		case <-time.After(pingInterval):
		case <-ctx.Done():
			return
		}
	}
}

// AddSeen records a message received from Google Messages for missed-message detection. It returns
// the SMS event the message matches if the event arrived first.
func (a *Agent) AddSeen(msg *SeenMessage) *SMSEvent {
	return a.Matcher.AddSeen(msg, time.Now())
}

// SIMs returns the newest SIM list, or nil if the phone hasn't sent one.
func (a *Agent) SIMs() *SIMsEvent {
	a.lock.RLock()
	defer a.lock.RUnlock()
	return a.sims
}

// HealthWarnings returns the warnings of the newest health report.
func (a *Agent) HealthWarnings() []string {
	a.lock.RLock()
	defer a.lock.RUnlock()
	return a.healthWarnings
}

// Status summarizes the link for the bridge state. It only contains values that rarely change,
// as any change makes the bridge state be sent again.
func (a *Agent) Status() map[string]any {
	a.lock.RLock()
	defer a.lock.RUnlock()
	warnings := a.healthWarnings
	if warnings == nil {
		warnings = []string{}
	}
	return map[string]any{
		"stream_connected": a.streamUp,
		"health_known":     a.health != nil,
		"health_warnings":  warnings,
		"sims_known":       a.sims != nil,
	}
}

func (a *Agent) envelope(typ string) Envelope {
	return Envelope{V: Version, Phone: a.cfg.Phone, Type: typ, Time: time.Now().Unix()}
}

func (a *Agent) publish(ctx context.Context, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	a.publishLock.Lock()
	defer a.publishLock.Unlock()
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		lastErr = a.ntfy.Publish(reqCtx, a.cfg.WriteTopic, data)
		cancel()
		if lastErr == nil {
			return nil
		}
		select {
		case <-time.After(time.Duration(attempt+1) * 2 * time.Second):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return lastErr
}

// ReportState tells the phone the bridge's state if it changed since the last report.
func (a *Agent) ReportState(ctx context.Context, state, detail string) {
	a.lock.Lock()
	if a.lastState == state && a.lastDetail == detail {
		a.lock.Unlock()
		return
	}
	a.lastState, a.lastDetail = state, detail
	a.lock.Unlock()
	err := a.publish(ctx, &StateEvent{Envelope: a.envelope(TypeState), State: state, Detail: detail})
	if err != nil {
		a.log.Warn().Err(err).Str("state", state).Msg("Failed to send bridge state to phone agent")
		// Try again on the next report
		a.lock.Lock()
		a.lastState, a.lastDetail = "", ""
		a.lock.Unlock()
		return
	}
	a.log.Debug().Str("state", state).Str("detail", detail).Msg("Sent bridge state to phone agent")
}

// Ping asks the phone for a pong and a fresh health report.
func (a *Agent) Ping(ctx context.Context) {
	id := random.String(12)
	a.lock.Lock()
	a.lastPingID = id
	a.lock.Unlock()
	err := a.publish(ctx, &PingEvent{Envelope: a.envelope(TypePing), ID: id})
	if err != nil {
		a.log.Warn().Err(err).Msg("Failed to ping phone agent")
	}
}
