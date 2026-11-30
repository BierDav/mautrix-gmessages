package libgm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"
	"go.mau.fi/util/pblite"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// withAuthTimings shortens the auth recovery timings for one test.
func withAuthTimings(t *testing.T, backoff []time.Duration, rejections int, rejectedWindow, window time.Duration) {
	t.Helper()
	oldBackoff, oldRejections, oldRejectedWindow, oldWindow, oldInterval :=
		authRetryBackoff, authGiveUpRejections, authGiveUpRejectedWindow, authGiveUpWindow, minAuthRefreshInterval
	authRetryBackoff, authGiveUpRejections, authGiveUpRejectedWindow, authGiveUpWindow, minAuthRefreshInterval =
		backoff, rejections, rejectedWindow, window, 0
	t.Cleanup(func() {
		authRetryBackoff, authGiveUpRejections, authGiveUpRejectedWindow, authGiveUpWindow, minAuthRefreshInterval =
			oldBackoff, oldRejections, oldRejectedWindow, oldWindow, oldInterval
	})
}

func TestAuthFailureTrackerBackoff(t *testing.T) {
	var tr authFailureTracker
	now := time.Now()
	want := []time.Duration{5 * time.Second, 15 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 3 * time.Minute, 3 * time.Minute}
	for i, w := range want {
		giveUp, backoff, _ := tr.record(0, now, authFailureRejected)
		if giveUp {
			t.Fatalf("failure %d: gave up without any time passing", i+1)
		}
		if backoff != w {
			t.Errorf("failure %d: backoff %s, want %s", i+1, backoff, w)
		}
	}
	if !tr.reset() {
		t.Error("reset after failures reported none")
	}
	if tr.reset() {
		t.Error("second reset reported failures")
	}
	if _, backoff, _ := tr.record(0, now, authFailureRejected); backoff != want[0] {
		t.Errorf("backoff after reset %s, want %s", backoff, want[0])
	}
}

func TestAuthFailureTrackerGivesUpOnlyAfterRepeatedRejectionsOverTheWindow(t *testing.T) {
	var tr authFailureTracker
	start := time.Now()
	// Rejections in quick succession are not enough...
	for i := 0; i < 10; i++ {
		if giveUp, _, _ := tr.record(0, start.Add(time.Duration(i)*time.Second), authFailureRefreshRejected); giveUp {
			t.Fatalf("gave up after %d rejections within %ds", i+1, i)
		}
	}
	// ...but once the window has passed, they are.
	if giveUp, _, _ := tr.record(0, start.Add(authGiveUpRejectedWindow), authFailureRefreshRejected); !giveUp {
		t.Fatal("didn't give up after repeated rejections over the window")
	}
}

func TestAuthFailureTrackerNeedsRepeatedRejections(t *testing.T) {
	var tr authFailureTracker
	start := time.Now()
	// One failure long ago and one now: the window has passed but there were too few rejections.
	tr.record(0, start, authFailureRefreshRejected)
	if giveUp, _, _ := tr.record(0, start.Add(authGiveUpRejectedWindow+time.Minute), authFailureRefreshRejected); giveUp {
		t.Fatal("gave up after only two rejections")
	}
}

func TestAuthFailureTrackerConfirmsCookieRejection(t *testing.T) {
	var tr authFailureTracker
	start := time.Now()
	for range len(authRetryBackoff) {
		tr.record(0, start, authFailureUnconfirmed)
	}
	if giveUp, backoff, _ := tr.record(0, start, authFailureCookieRejected); giveUp || backoff != cookieRejectionConfirmation {
		t.Fatalf("first rejection gave up = %t, backoff = %s", giveUp, backoff)
	}
	if giveUp, _, _ := tr.record(0, start.Add(time.Second), authFailureCookieRejected); giveUp {
		t.Fatal("gave up before the confirmation interval")
	}
	now := start.Add(cookieRejectionConfirmation)
	if giveUp, _, _ := tr.record(0, now, authFailureRefreshRejected); giveUp {
		t.Fatal("an ambiguous refresh rejection confirmed the cookie rejection")
	}
	if giveUp, _, _ := tr.record(0, now, authFailureCookieRejected); !giveUp {
		t.Fatal("didn't give up after a confirmed cookie rejection")
	}
	tr.reset()
	if giveUp, _, _ := tr.record(0, now, authFailureCookieRejected); giveUp {
		t.Fatal("a cookie rejection survived successful authentication")
	}
	tr.resetSession(false)
	if giveUp, _, _ := tr.record(1, now.Add(time.Minute), authFailureCookieRejected); giveUp {
		t.Fatal("a cookie rejection survived replacing the session")
	}
}

func TestAuthFailureTrackerGivesUpAfterHardWindowWithoutRejections(t *testing.T) {
	var tr authFailureTracker
	start := time.Now()
	for i := 0; i < authGiveUpRejections; i++ {
		if giveUp, _, _ := tr.record(0, start.Add(time.Duration(i)*time.Minute), authFailureRejected); giveUp {
			t.Fatalf("gave up after %d transient failures", i+1)
		}
	}
	if giveUp, _, _ := tr.record(0, start.Add(authGiveUpRejectedWindow), authFailureRejected); giveUp {
		t.Fatal("gave up after the rejected window although the refresh was never rejected")
	}
	if giveUp, _, _ := tr.record(0, start.Add(authGiveUpWindow), authFailureRejected); !giveUp {
		t.Fatal("didn't give up after the hard window")
	}
}

func TestIsAuthRejection(t *testing.T) {
	resp := func(code int) *http.Response { return &http.Response{StatusCode: code} }
	cases := []struct {
		err  error
		want bool
	}{
		{events.HTTPError{Resp: resp(401)}, true},
		{events.HTTPError{Resp: resp(403)}, true},
		{events.HTTPError{Resp: resp(500)}, false},
		{events.RequestError{Data: events.ErrInvalidCredentials.Data, HTTP: &events.HTTPError{Resp: resp(401)}}, true},
		{events.ErrInvalidCredentials, true},
		{errors.New("connection reset"), false},
		{nil, false},
	}
	for i, c := range cases {
		if got := isAuthRejection(c.err); got != c.want {
			t.Errorf("case %d (%v): got %v, want %v", i, c.err, got, c.want)
		}
	}
}

// fakeGoogle is an http.RoundTripper standing in for Google's servers.
type fakeGoogle struct {
	t        *testing.T
	lock     sync.Mutex
	handlers map[string]func(req *http.Request, n int) *http.Response
	calls    map[string]int
	cookies  map[string][]string
}

func newFakeGoogle(t *testing.T) *fakeGoogle {
	return &fakeGoogle{
		t:        t,
		handlers: make(map[string]func(req *http.Request, n int) *http.Response),
		calls:    make(map[string]int),
		cookies:  make(map[string][]string),
	}
}

func (f *fakeGoogle) handle(url string, fn func(req *http.Request, n int) *http.Response) {
	f.lock.Lock()
	f.handlers[url] = fn
	f.lock.Unlock()
}

func (f *fakeGoogle) count(url string) int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.calls[url]
}

func (f *fakeGoogle) RoundTrip(req *http.Request) (*http.Response, error) {
	url := req.URL.String()
	f.lock.Lock()
	f.calls[url]++
	n := f.calls[url]
	var sent []string
	for _, c := range req.Cookies() {
		sent = append(sent, c.Name+"="+c.Value)
	}
	f.cookies[url] = sent
	fn, ok := f.handlers[url]
	f.lock.Unlock()
	if !ok {
		return respond(req, http.StatusOK, ContentTypePBLite, []byte("[]")), nil
	}
	return fn(req, n), nil
}

func respond(req *http.Request, status int, contentType string, body []byte) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": {contentType}},
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}
}

func respondProto(t *testing.T, req *http.Request, msg proto.Message) *http.Response {
	data, err := pblite.Marshal(msg)
	if err != nil {
		t.Fatalf("failed to marshal %T: %v", msg, err)
	}
	return respond(req, http.StatusOK, ContentTypePBLite, data)
}

// invalidCredentialsBody is the pblite ErrorResponse Google sends with a 401.
var invalidCredentialsBody = []byte(`[16,"Request had invalid authentication credentials. Expected OAuth 2 access token, login cookie or other valid authentication credential. See https://developers.google.com/identity/sign-in/web/devconsole-project."]`)

var invalidSessionCookieBody = []byte(`[16,"Request had invalid authentication credentials.",[["type.googleapis.com/google.rpc.ErrorInfo",["SESSION_COOKIE_INVALID","googleapis.com",null]]]]`)

func TestIsSessionCookieInvalid(t *testing.T) {
	info, err := anypb.New(&errdetails.ErrorInfo{Reason: "SESSION_COOKIE_INVALID", Domain: "googleapis.com"})
	if err != nil {
		t.Fatal(err)
	}
	binary, err := proto.Marshal(&statuspb.Status{Code: 16, Details: []*anypb.Any{info}})
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(info.GetValue())
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name, contentType string
		status            int
		body              []byte
		want              bool
	}{
		{"positional", ContentTypePBLite, 401, invalidSessionCookieBody, true},
		{"binary detail", ContentTypePBLite, 401, fmt.Appendf(nil, `[16,"",[["type.googleapis.com/google.rpc.ErrorInfo",%s]]]`, encoded), true},
		{"protobuf", ContentTypeProtobuf, 401, binary, true},
		{"json", "application/json", 401, []byte(`{"error":{"details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"SESSION_COOKIE_INVALID"}]}}`), true},
		{"other status", ContentTypePBLite, 403, invalidSessionCookieBody, false},
		{"missing reason", ContentTypePBLite, 401, invalidCredentialsBody, false},
		{"substring", ContentTypePBLite, 401, []byte(`[16,"SESSION_COOKIE_INVALID"]`), false},
		{"other detail type", ContentTypePBLite, 401, []byte(`[16,"",[["type.googleapis.com/example.Other",["SESSION_COOKIE_INVALID"]]]]`), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := respond(nil, tc.status, tc.contentType, tc.body)
			httpErr := events.HTTPError{Resp: resp, Body: tc.body}
			wrapped := fmt.Errorf("refresh failed: %w", events.RequestError{HTTP: &httpErr, Data: events.ErrInvalidCredentials.Data})
			if got := isSessionCookieInvalid(wrapped); got != tc.want {
				t.Errorf("isSessionCookieInvalid = %t, want %t", got, tc.want)
			}
		})
	}
}

func respondUnauthorized(req *http.Request) *http.Response {
	return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidCredentialsBody)
}

// heartbeatMessage is a long polling stream message.
var heartbeatMessage = func() []byte {
	data, err := pblite.Marshal(&gmproto.LongPollingPayload{Heartbeat: &gmproto.EmptyArr{}})
	if err != nil {
		panic(err)
	}
	return data
}()

// respondOpenStream returns an open long polling stream that sends a heartbeat and then stays open until the
// request is cancelled or the client closes it.
func respondOpenStream(req *http.Request) *http.Response {
	pr, pw := io.Pipe()
	go func() {
		_, _ = pw.Write([]byte("[["))
		_, _ = pw.Write(heartbeatMessage)
		<-req.Context().Done()
		_ = pw.CloseWithError(req.Context().Err())
	}()
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {ContentTypePBLite}},
		Body:       pr,
		Request:    req,
	}
}

func refreshOK(t *testing.T, token string) func(req *http.Request, n int) *http.Response {
	return func(req *http.Request, n int) *http.Response {
		return respondProto(t, req, &gmproto.RegisterRefreshResponse{TokenData: &gmproto.TokenData{
			TachyonAuthToken: []byte(token),
			TTL:              (24 * time.Hour).Microseconds(),
		}})
	}
}

func configWithEmail(t *testing.T, email string) func(req *http.Request, n int) *http.Response {
	return func(req *http.Request, n int) *http.Response {
		data, err := proto.Marshal(&gmproto.Config{
			ClientVersion: "20260902",
			DeviceInfo:    &gmproto.Config_DeviceInfo{Email: email, DeviceID: uuid.NewString()},
		})
		if err != nil {
			t.Fatalf("failed to marshal config: %v", err)
		}
		return respond(req, http.StatusOK, ContentTypeProtobuf, data)
	}
}

type eventRecorder struct {
	lock   sync.Mutex
	events []any
	ch     chan any
}

func newEventRecorder() *eventRecorder {
	return &eventRecorder{ch: make(chan any, 100)}
}

func (r *eventRecorder) handle(evt any) {
	r.lock.Lock()
	r.events = append(r.events, evt)
	r.lock.Unlock()
	select {
	case r.ch <- evt:
	default:
	}
}

// waitFor waits for an event matching fn, failing the test on timeout.
func (r *eventRecorder) waitFor(t *testing.T, what string, fn func(evt any) bool) any {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for {
		select {
		case evt := <-r.ch:
			if fn(evt) {
				return evt
			}
		case <-timeout:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (r *eventRecorder) snapshot() []any {
	r.lock.Lock()
	defer r.lock.Unlock()
	return append([]any(nil), r.events...)
}

func (r *eventRecorder) countOf(fn func(evt any) bool) int {
	r.lock.Lock()
	defer r.lock.Unlock()
	n := 0
	for _, evt := range r.events {
		if fn(evt) {
			n++
		}
	}
	return n
}

func isEvent[T any](evt any) bool {
	_, ok := evt.(T)
	return ok
}

// newTestGoogleClient returns a client for a paired Google account session that talks to fake.
func newTestGoogleClient(t *testing.T, fake *fakeGoogle) (*Client, *eventRecorder) {
	ad := NewAuthData()
	ad.Browser = &gmproto.Device{UserID: 1, SourceID: "browser", Network: util.GoogleNetwork}
	ad.Mobile = &gmproto.Device{UserID: 2, SourceID: "user@example.com", Network: util.GoogleNetwork}
	ad.TachyonAuthToken = []byte("old-token")
	ad.TachyonExpiry = time.Now().Add(20 * time.Hour)
	ad.TachyonTTL = (24 * time.Hour).Microseconds()
	ad.DestRegID = uuid.New()
	ad.PairingID = uuid.New()
	ad.Cookies = map[string]string{"SID": "sid", "SAPISID": "sapisid", "__Secure-1PSIDTS": "old-psidts"}
	cli := NewClient(ad, nil, zerolog.New(zerolog.NewTestWriter(t)), exhttp.ClientSettings{})
	cli.http = &http.Client{Transport: fake}
	cli.lphttp = &http.Client{Transport: fake}
	rec := newEventRecorder()
	cli.SetEventHandler(rec.handle)
	return cli, rec
}

func TestLongPollRecoversFromOne401(t *testing.T) {
	withAuthTimings(t, []time.Duration{10 * time.Millisecond}, 3, 10*time.Minute, 30*time.Minute)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			return respondUnauthorized(req)
		}
		return respondOpenStream(req)
	})
	var rotated atomic.Bool
	fake.handle(util.RotateCookiesURL, func(req *http.Request, n int) *http.Response {
		rotated.Store(true)
		resp := respond(req, http.StatusOK, "text/plain", nil)
		resp.Header.Add("Set-Cookie", "__Secure-1PSIDTS=new-psidts; Domain=.google.com; Path=/; Secure; HttpOnly")
		return resp
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, rec := newTestGoogleClient(t, fake)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
		close(done)
	}()

	temp := rec.waitFor(t, "ListenTemporaryError", isEvent[*events.ListenTemporaryError]).(*events.ListenTemporaryError)
	if !errors.Is(temp.Error, ErrAuthRecovering) {
		t.Errorf("temporary error %v doesn't wrap ErrAuthRecovering", temp.Error)
	}
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	cli.closeLongPolling()
	cancel()
	<-done

	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Errorf("got %d ListenFatalError events, want none", n)
	}
	if !rotated.Load() {
		t.Error("cookies weren't rotated")
	}
	if got := string(cli.AuthData.TachyonAuthToken); got != "new-token" {
		t.Errorf("tachyon token %q, want the refreshed one", got)
	}
	cli.AuthData.lock.RLock()
	psidts := cli.AuthData.Cookies["__Secure-1PSIDTS"]
	cli.AuthData.lock.RUnlock()
	if psidts != "new-psidts" {
		t.Errorf("__Secure-1PSIDTS %q, want the rotated one", psidts)
	}
	if failures, _, _ := cli.authFailures.snapshot(); failures != 0 {
		t.Errorf("%d auth failures still recorded after recovering", failures)
	}
}

func TestLongPollGivesUpAfterRepeatedRejections(t *testing.T) {
	withAuthTimings(t, []time.Duration{10 * time.Millisecond}, 3, 50*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	cli, rec := newTestGoogleClient(t, fake)

	start := time.Now()
	stillRunning := cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil)
	if stillRunning {
		t.Error("doLongPoll returned true after giving up")
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Errorf("gave up after %s, before the window", elapsed)
	}
	fatal := rec.countOf(isEvent[*events.ListenFatalError])
	if fatal != 1 {
		t.Fatalf("got %d ListenFatalError events, want 1", fatal)
	}
	if temp := rec.countOf(isEvent[*events.ListenTemporaryError]); temp < 2 {
		t.Errorf("got %d ListenTemporaryError events before giving up, want at least 2", temp)
	}
	if polls := fake.count(util.ReceiveMessagesURLGoogle); polls < 3 {
		t.Errorf("long polling was tried %d times, want at least 3", polls)
	}
	// The fatal error is still the polling 401, so the bridge reports it as before.
	var evt *events.ListenFatalError
	for _, e := range rec.snapshot() {
		if f, ok := e.(*events.ListenFatalError); ok {
			evt = f
		}
	}
	var httpErr events.HTTPError
	if !errors.As(evt.Error, &httpErr) || httpErr.Action != "polling" || httpErr.Resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("fatal error %v isn't the polling 401", evt.Error)
	}
}

func withCookieConfirmation(t *testing.T, d time.Duration) {
	old := cookieRejectionConfirmation
	cookieRejectionConfirmation = d
	t.Cleanup(func() { cookieRejectionConfirmation = old })
}

func TestLongPollGivesUpAfterConfirmedCookieRejection(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 20*time.Millisecond)

	rejected := func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, "text/plain", nil)
	}
	cases := []struct {
		name     string
		handlers map[string]func(req *http.Request, n int) *http.Response
	}{
		{"token refresh rejected", map[string]func(req *http.Request, n int) *http.Response{
			util.RegisterRefreshURL: rejected,
		}},
		{"rotation and refresh rejected", map[string]func(req *http.Request, n int) *http.Response{
			util.RotateCookiesURL:   rejected,
			util.RegisterRefreshURL: rejected,
		}},
		{"config probe rejected", map[string]func(req *http.Request, n int) *http.Response{
			util.ConfigURL: rejected,
		}},
		{"rotation rejected and signed out", map[string]func(req *http.Request, n int) *http.Response{
			util.RotateCookiesURL: rejected,
			util.ConfigURL:        configWithEmail(t, ""),
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newFakeGoogle(t)
			fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
				return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
			})
			fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
			fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
			for url, fn := range tc.handlers {
				fake.handle(url, fn)
			}
			cli, rec := newTestGoogleClient(t, fake)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			start := time.Now()
			cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
			if time.Since(start) < cookieRejectionConfirmation {
				t.Fatal("long polling stopped before confirmation")
			}
			if got := fake.count(util.ReceiveMessagesURLGoogle); got != 2 {
				t.Errorf("polled %d times, want 2", got)
			}
			last := rec.snapshot()
			fatal, ok := last[len(last)-1].(*events.ListenFatalError)
			if !ok || !errors.Is(fatal.Error, ErrAuthRecoveryExhausted) {
				t.Fatalf("last event %v doesn't report exhausted auth recovery", last[len(last)-1])
			}
		})
	}
}

// A rejected cookie rotation is only a hint: when the token refresh and config probe after it work, two
// SESSION_COOKIE_INVALID polls must not log the session out through the fast path.
func TestRejectedRotationAloneDoesNotConfirmCookieRejection(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 5*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
	})
	fake.handle(util.RotateCookiesURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, "text/plain", nil)
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, rec := newTestGoogleClient(t, fake)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
	if got := fake.count(util.ReceiveMessagesURLGoogle); got < 3 {
		t.Fatalf("polled %d times, want the slow path to keep retrying", got)
	}
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Fatalf("got %d ListenFatalError events, want none", n)
	}
}

func TestCookieConfirmationStartsOverWhenRecoveryWorksOrCookiesChange(t *testing.T) {
	var tr authFailureTracker
	start := time.Now()
	tr.cookiesSeen(0, 1)
	tr.record(0, start, authFailureCookieRejected)
	if !tr.cookieConfirmationPending() {
		t.Fatal("no confirmation pending after a cookie rejection")
	}
	tr.record(0, start.Add(time.Second), authFailureRejected)
	if tr.cookieConfirmationPending() {
		t.Fatal("a successful recovery didn't start the confirmation over")
	}
	tr.record(0, start.Add(2*time.Second), authFailureCookieRejected)
	tr.cookiesSeen(0, 2)
	if giveUp, _, _ := tr.record(0, start.Add(2*time.Second+cookieRejectionConfirmation), authFailureCookieRejected); giveUp {
		t.Fatal("a rejection of new cookies confirmed the rejection of the old ones")
	}
	tr.cookiesSeen(0, 2)
	if giveUp, _, _ := tr.record(0, start.Add(3*time.Second+2*cookieRejectionConfirmation), authFailureCookieRejected); !giveUp {
		t.Fatal("two rejections of the same cookies didn't confirm")
	}
}

// A proactive token refresh rejected while a cookie rejection waits for confirmation must not push the
// session back to the slow path: the loop polls with the still valid token instead.
func TestPendingCookieConfirmationPollsWithUsableToken(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 20*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidCredentialsBody)
	})
	cli, rec := newTestGoogleClient(t, fake)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		// From now on the token is due for a proactive refresh, but still valid.
		cli.AuthData.lock.Lock()
		cli.AuthData.TachyonExpiry = time.Now().Add(RefreshTachyonBuffer / 2)
		cli.AuthData.lock.Unlock()
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
	if got := fake.count(util.ReceiveMessagesURLGoogle); got != 2 {
		t.Errorf("polled %d times, want 2", got)
	}
	last := rec.snapshot()
	if fatal, ok := last[len(last)-1].(*events.ListenFatalError); !ok || !errors.Is(fatal.Error, ErrAuthRecoveryExhausted) {
		t.Fatalf("last event %v doesn't report exhausted auth recovery", last[len(last)-1])
	}
}

// When the token can't be used any more, the refresh before the next poll is rejected instead of the poll.
// That rejection confirms the pending cookie rejection rather than starting the slow path.
func TestPendingCookieConfirmationAcceptsRejectedRefresh(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 20*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidCredentialsBody)
	})
	cli, rec := newTestGoogleClient(t, fake)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		cli.AuthData.lock.Lock()
		cli.AuthData.TachyonExpiry = time.Now().Add(-time.Minute)
		cli.AuthData.lock.Unlock()
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	start := time.Now()
	cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
	if time.Since(start) < cookieRejectionConfirmation {
		t.Fatal("gave up before the confirmation interval")
	}
	if got := fake.count(util.ReceiveMessagesURLGoogle); got != 1 {
		t.Errorf("polled %d times, want 1", got)
	}
	last := rec.snapshot()
	if fatal, ok := last[len(last)-1].(*events.ListenFatalError); !ok || !errors.Is(fatal.Error, ErrAuthRecoveryExhausted) {
		t.Fatalf("last event %v doesn't report exhausted auth recovery", last[len(last)-1])
	}
}

func TestClassifyCookieRejectionKeepsAmbiguousFailuresOnSlowPath(t *testing.T) {
	if got := classifyAuthCheck(authRefreshResult{conclusive: true, rejected: true, cached: true}, false, true); got == authFailureCookieRejected {
		t.Fatal("a cached recovery result confirmed the cookie rejection")
	}
	if got := classifyAuthCheck(authRefreshResult{}, false, true); got != authFailureRejected {
		t.Errorf("a successful recovery was classified as %v", got)
	}
	if got := classifyAuthCheck(authRefreshResult{err: errors.New("network error")}, false, true); got != authFailureUnconfirmed {
		t.Errorf("a network error was classified as %v", got)
	}
	if got := classifyAuthCheck(authRefreshResult{conclusive: true, rejected: true}, false, false); got != authFailureRefreshRejected {
		t.Errorf("a generic rejection was classified as %v", got)
	}
}

func TestQRLoginUsesCookieFreeLongPolling(t *testing.T) {
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURL, func(req *http.Request, n int) *http.Response {
		return respondOpenStream(req)
	})
	ad := NewAuthData()
	ad.Browser = &gmproto.Device{SourceID: "qr-browser"}
	ad.TachyonAuthToken = []byte("qr-token")
	ad.TachyonExpiry = time.Now().Add(24 * time.Hour)
	cli := NewClient(ad, nil, zerolog.Nop(), exhttp.ClientSettings{})
	cli.lphttp = &http.Client{Transport: fake}
	rec := newEventRecorder()
	cli.SetEventHandler(rec.handle)
	if !cli.IsLoggedIn() || ad.HasCookies() {
		t.Fatal("QR pairing must be logged in without cookies")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
		close(done)
	}()
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	cli.closeLongPolling()
	cancel()
	<-done
	if fake.count(util.ReceiveMessagesURL) != 1 || fake.count(util.ReceiveMessagesURLGoogle) != 0 {
		t.Fatal("QR pairing used the wrong long-poll URL")
	}
}

func TestLongPollStopsAtOnceWhenPairingIsGone(t *testing.T) {
	withAuthTimings(t, []time.Duration{10 * time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusNotFound, ContentTypePBLite, []byte(`[5,"Requested entity was not found."]`))
	})
	cli, rec := newTestGoogleClient(t, fake)

	cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil)
	var fatal *events.ListenFatalError
	for _, e := range rec.snapshot() {
		if f, ok := e.(*events.ListenFatalError); ok {
			fatal = f
		}
	}
	if fatal == nil || !errors.Is(fatal.Error, events.ErrRequestedEntityNotFound) {
		t.Fatalf("want a ListenFatalError with ErrRequestedEntityNotFound, got %v", fatal)
	}
	if polls := fake.count(util.ReceiveMessagesURLGoogle); polls != 1 {
		t.Errorf("long polling was tried %d times, want 1", polls)
	}
}

func TestRequestIsRetriedOnceAfterRefreshingCredentials(t *testing.T) {
	withAuthTimings(t, []time.Duration{10 * time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	var tokens []string
	var tokensLock sync.Mutex
	fake.handle(util.SendMessageURLGoogle, func(req *http.Request, n int) *http.Response {
		body, _ := io.ReadAll(req.Body)
		var msg gmproto.OutgoingRPCMessage
		if err := pblite.Unmarshal(body, &msg); err != nil {
			t.Errorf("failed to parse request: %v", err)
		}
		tokensLock.Lock()
		tokens = append(tokens, string(msg.GetAuth().GetTachyonAuthToken()))
		tokensLock.Unlock()
		if n == 1 {
			return respondUnauthorized(req)
		}
		return respond(req, http.StatusOK, ContentTypePBLite, []byte("[]"))
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, _ := newTestGoogleClient(t, fake)

	err := cli.UpdateSettings(context.Background(), &gmproto.SettingsUpdateRequest{})
	if err != nil {
		t.Fatalf("request failed after refresh: %v", err)
	}
	if len(tokens) != 2 || tokens[0] != "old-token" || tokens[1] != "new-token" {
		t.Errorf("requests carried tokens %q, want the old one and then the refreshed one", tokens)
	}
}

func TestRequestIsNotRetriedWhenRefreshIsRejected(t *testing.T) {
	withAuthTimings(t, []time.Duration{10 * time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.SendMessageURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	cli, rec := newTestGoogleClient(t, fake)

	err := cli.UpdateSettings(context.Background(), &gmproto.SettingsUpdateRequest{})
	if !isAuthRejection(err) {
		t.Fatalf("want the auth rejection, got %v", err)
	}
	if n := fake.count(util.SendMessageURLGoogle); n != 1 {
		t.Errorf("request was sent %d times, want 1", n)
	}
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Errorf("a rejected request sent %d ListenFatalError events, want none", n)
	}
}
