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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeNtfy struct {
	t         *testing.T
	lock      sync.Mutex
	sinces    []string
	published []map[string]any
	stream    []string
}

func (f *fakeNtfy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer tk_test" {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/prism-gmessages/json":
		f.lock.Lock()
		f.sinces = append(f.sinces, r.URL.Query().Get("since"))
		first := len(f.sinces) == 1
		f.lock.Unlock()
		if first {
			for i, msg := range f.stream {
				line, _ := json.Marshal(map[string]any{"id": fmt.Sprintf("m%d", i), "time": 1, "event": "message", "topic": "prism-gmessages", "message": msg})
				_, _ = w.Write(append(line, '\n'))
			}
		}
		// End the stream so the agent reconnects with since=<last ID>
	case r.Method == http.MethodPost && r.URL.Path == "/gmessages-phone":
		body, _ := io.ReadAll(r.Body)
		var parsed map[string]any
		require.NoError(f.t, json.Unmarshal(body, &parsed))
		f.lock.Lock()
		f.published = append(f.published, parsed)
		f.lock.Unlock()
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestAgentStreamAndPublish(t *testing.T) {
	now := time.Now()
	fake := &fakeNtfy{t: t, stream: []string{
		exampleSIMs,
		strings.Replace(exampleSIMs, `"time":1795000000`, `"time":1`, 1), // older, ignored
		strings.Replace(exampleHealth, `"bucket":10`, `"bucket":45`, 1),
		fmt.Sprintf(`{"v":1,"phone":"david-pixel","type":"sms","time":1,"kind":"sms","dir":"in","sub":1,"at":%d,"addrs":["aa"],"status":"complete"}`, now.UnixMilli()),
		`{"v":1,"phone":"other-phone","type":"sims","time":1795000001,"sims":[]}`,
		`{"v":2,"phone":"david-pixel","type":"sims","time":1795000002,"sims":[]}`,
	}}
	server := httptest.NewServer(fake)
	defer server.Close()

	var lock sync.Mutex
	var simsCalls, healthCalls int
	var healthChanged bool
	agent := New(Config{
		NtfyURL:    server.URL,
		ReadTopic:  "prism-gmessages",
		WriteTopic: "gmessages-phone",
		Token:      "tk_test",
		Phone:      "david-pixel",
	}, server.Client(), zerolog.Nop(), Handlers{
		OnSIMs: func(ctx context.Context, evt *SIMsEvent) {
			lock.Lock()
			simsCalls++
			lock.Unlock()
		},
		OnHealth: func(ctx context.Context, evt *HealthEvent, changed bool) {
			lock.Lock()
			healthCalls++
			healthChanged = changed
			lock.Unlock()
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go agent.subscribeLoop(ctx)

	require.Eventually(t, func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return len(fake.sinces) >= 2
	}, 5*time.Second, 10*time.Millisecond)
	fake.lock.Lock()
	assert.Equal(t, initialSince, fake.sinces[0])
	assert.Equal(t, "m5", fake.sinces[1], "reconnects from the last message")
	fake.lock.Unlock()

	lock.Lock()
	assert.Equal(t, 1, simsCalls, "older and foreign SIM lists are ignored")
	assert.Equal(t, 1, healthCalls)
	assert.True(t, healthChanged)
	lock.Unlock()
	require.NotNil(t, agent.SIMs())
	assert.Equal(t, int64(1795000000), agent.SIMs().Time)
	assert.Len(t, agent.HealthWarnings(), 1)
	assert.Equal(t, 1, agent.Matcher.PendingCount())
	status := agent.Status()
	assert.Equal(t, true, status["sims_known"])

	// The SMS gets matched by a message from Google Messages
	evt := agent.AddSeen(&SeenMessage{ConversationID: "c", MessageID: "x", Timestamp: now, Protocol: ProtocolSMS, ParticipantHashes: []string{"aa"}})
	require.NotNil(t, evt)
	assert.Equal(t, 0, agent.Matcher.PendingCount())

	agent.ReportState(ctx, StateConnected, "")
	agent.ReportState(ctx, StateConnected, "") // deduplicated
	agent.ReportState(ctx, StatePhoneNotResponding, "gm-phone-not-responding: no answer")
	agent.Ping(ctx)
	fake.lock.Lock()
	defer fake.lock.Unlock()
	require.Len(t, fake.published, 3)
	assert.Equal(t, "state", fake.published[0]["type"])
	assert.Equal(t, "connected", fake.published[0]["state"])
	assert.Equal(t, "david-pixel", fake.published[0]["phone"])
	assert.EqualValues(t, 1, fake.published[0]["v"])
	assert.Equal(t, "phone-not-responding", fake.published[1]["state"])
	assert.Equal(t, "gm-phone-not-responding: no answer", fake.published[1]["detail"])
	assert.Equal(t, "ping", fake.published[2]["type"])
	assert.NotEmpty(t, fake.published[2]["id"])
}

func TestAgentPublishError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()
	n := &Ntfy{BaseURL: server.URL, HTTP: server.Client()}
	err := n.Publish(context.Background(), "t", []byte("x"))
	var httpErr *HTTPError
	require.ErrorAs(t, err, &httpErr)
	assert.Equal(t, http.StatusForbidden, httpErr.StatusCode)
}

// A proxy that keeps the response open but stops forwarding must not leave the bridge on stale data.
func TestSubscribeIdleTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, `{"id":"1","time":1,"event":"message","topic":"t","message":"hi"}`)
		w.(http.Flusher).Flush()
		if r.URL.Query().Get("since") == "keepalive" {
			for i := 0; i < 8; i++ {
				time.Sleep(50 * time.Millisecond)
				fmt.Fprintln(w, `{"id":"k","time":1,"event":"keepalive","topic":"t"}`)
				w.(http.Flusher).Flush()
			}
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	n := &Ntfy{BaseURL: srv.URL, HTTP: srv.Client(), IdleTimeout: 200 * time.Millisecond}

	start := time.Now()
	var got []string
	lastID, err := n.Subscribe(context.Background(), "t", "all", func(msg *NtfyMessage) { got = append(got, msg.Message) })
	assert.ErrorIs(t, err, ErrIdle)
	assert.Equal(t, "1", lastID)
	assert.Equal(t, []string{"hi"}, got)
	assert.Less(t, time.Since(start), 5*time.Second)

	// Keepalives keep a quiet stream open past the idle timeout
	start = time.Now()
	_, err = n.Subscribe(context.Background(), "t", "keepalive", func(msg *NtfyMessage) {})
	assert.NotErrorIs(t, err, ErrIdle)
	assert.GreaterOrEqual(t, time.Since(start), 400*time.Millisecond)
}
