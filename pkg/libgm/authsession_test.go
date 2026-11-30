package libgm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

func withInvalidStreamBackoff(t *testing.T, d time.Duration) {
	old := invalidStreamBackoff
	invalidStreamBackoff = d
	t.Cleanup(func() { invalidStreamBackoff = old })
}

func rotatingCookie(req *http.Request, n int) *http.Response {
	resp := respond(req, http.StatusOK, "text/plain", nil)
	resp.Header.Add("Set-Cookie", fmt.Sprintf("__Secure-1PSIDTS=psidts-%d; Domain=.google.com; Path=/; Secure", n))
	return resp
}

// Saving the login (MarshalJSON) while a forced refresh rewrites the token, the cookies and the session ID
// must not race. Run with -race.
func TestAuthDataSaveDoesNotRaceWithRefresh(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.RotateCookiesURL, rotatingCookie)
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		resp := refreshOK(t, fmt.Sprintf("token-%d", n))(req, n)
		resp.Header.Add("Set-Cookie", fmt.Sprintf("SIDCC=sidcc-%d; Path=/", n))
		return resp
	})
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, _ := newTestGoogleClient(t, fake)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := json.Marshal(cli.AuthData); err != nil {
				t.Errorf("failed to marshal auth data: %v", err)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = cli.FetchConfig(context.Background())
		}
	}()
	for i := 0; i < 20; i++ {
		if res := cli.refreshAfterAuthRejection(context.Background()); !res.ok() {
			t.Fatalf("refresh %d failed: %+v", i, res)
		}
	}
	close(stop)
	wg.Wait()
}

// A token refresh that was in flight when the session was disconnected and its pairing cleared must not
// bring the token back, change cookies or send events.
func TestRefreshInFlightDuringDisconnectChangesNothing(t *testing.T) {
	fake := newFakeGoogle(t)
	started := make(chan struct{})
	release := make(chan struct{})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		close(started)
		<-release
		resp := refreshOK(t, "resurrected-token")(req, n)
		resp.Header.Add("Set-Cookie", "__Secure-1PSIDTS=late-psidts; Path=/")
		return resp
	})
	cli, rec := newTestGoogleClient(t, fake)

	result := make(chan error, 1)
	go func() { result <- cli.refreshAuthTokenOpts(context.Background(), nil, true) }()
	<-started
	cli.Disconnect()
	cli.AuthData.ClearPairing()
	close(release)

	if err := <-result; !errors.Is(err, ErrClientDisconnected) {
		t.Errorf("refresh returned %v, want ErrClientDisconnected", err)
	}
	if token := cli.AuthData.tachyonToken(); token != nil {
		t.Errorf("token %q came back after the pairing was cleared", token)
	}
	cli.AuthData.lock.RLock()
	psidts := cli.AuthData.Cookies["__Secure-1PSIDTS"]
	cli.AuthData.lock.RUnlock()
	if psidts != "old-psidts" {
		t.Errorf("cookie changed to %q after disconnect", psidts)
	}
	for _, evt := range rec.snapshot() {
		switch evt.(type) {
		case *events.AuthTokenRefreshed, *events.CookiesUpdated:
			t.Errorf("got %T after disconnect", evt)
		}
	}
}

// Waiting for another credential refresh respects the caller's context, e.g. an unpair request on logout.
func TestAuthRefreshWaitRespectsContext(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	started := make(chan struct{})
	release := make(chan struct{})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			close(started)
			<-release
		}
		return refreshOK(t, "new-token")(req, n)
	})
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	fake.handle(util.SendMessageURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	cli, _ := newTestGoogleClient(t, fake)
	defer close(release)

	go cli.refreshAfterAuthRejection(context.Background())
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := cli.UpdateSettings(ctx, &gmproto.SettingsUpdateRequest{})
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("rejected request waited %s for another refresh despite its context", elapsed)
	}
	if !isAuthRejection(err) {
		t.Errorf("want the original rejection, got %v", err)
	}
}

// A 200 response that isn't a stream (a sign-in page) must not reset the auth failure budget, so alternating
// 401s and sign-in pages end in a terminal error instead of looping forever.
func TestLongPollAlternating401AndSignInPageGivesUp(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, 50*time.Millisecond)
	withInvalidStreamBackoff(t, time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		if n%2 == 1 {
			return respondUnauthorized(req)
		}
		return respond(req, http.StatusOK, "text/html; charset=utf-8", []byte("<!DOCTYPE html><title>Sign in</title>"))
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, rec := newTestGoogleClient(t, fake)

	done := make(chan bool, 1)
	go func() { done <- cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		cli.closeLongPolling()
		t.Fatal("long polling never gave up")
	}
	assertExhausted(t, rec)
	if n := rec.countOf(isEvent[*events.ListenRecovered]); n != 0 {
		t.Errorf("got %d ListenRecovered events from sign-in pages", n)
	}
}

// A malformed 200 that isn't HTML is retried with backoff, not at once, and doesn't count as recovered.
func TestLongPollBacksOffOnMalformedStream(t *testing.T) {
	withInvalidStreamBackoff(t, 20*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusOK, ContentTypePBLite, []byte("garbage"))
	})
	cli, rec := newTestGoogleClient(t, fake)

	go cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil)
	time.Sleep(200 * time.Millisecond)
	cli.closeLongPolling()
	// Backoff of 40, 60, 80ms...: a handful of polls, not thousands.
	if polls := fake.count(util.ReceiveMessagesURLGoogle); polls > 6 {
		t.Errorf("polled %d times in 200ms", polls)
	}
	if n := rec.countOf(isEvent[*events.ListenRecovered]); n != 0 {
		t.Errorf("got %d ListenRecovered events from malformed responses", n)
	}
	if n := rec.countOf(isEvent[*events.ListenTemporaryError]); n == 0 {
		t.Error("malformed responses weren't reported")
	}
}

// Exhausted 403 retries end in a typed error that the bridge maps to bad credentials.
func TestLongPollExhausted403IsTyped(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, 20*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, ContentTypePBLite, []byte(`[7,"The caller does not have permission"]`))
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, ContentTypePBLite, []byte(`[7,"The caller does not have permission"]`))
	})
	cli, rec := newTestGoogleClient(t, fake)

	cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil)
	fatal := assertExhausted(t, rec)
	var httpErr events.HTTPError
	if !errors.As(fatal.Error, &httpErr) || httpErr.Resp.StatusCode != http.StatusForbidden {
		t.Errorf("fatal error %v doesn't carry the 403", fatal.Error)
	}
}

// Connecting with a config without account email confirms the session before polling, and gives up with a
// typed error if the email doesn't come back.
func TestConnectWithoutEmailInConfigGivesUp(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, 20*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, ""))
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondOpenStream(req)
	})
	cli, rec := newTestGoogleClient(t, fake)
	// The long polling goroutine may still log after the test ended.
	cli.Logger = zerolog.Nop()
	if err := cli.FetchConfig(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cli.ConnectWithAuthRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer cli.Disconnect()
	rec.waitFor(t, "ListenFatalError", isEvent[*events.ListenFatalError])
	fatal := assertExhausted(t, rec)
	if !errors.Is(fatal.Error, ErrNoEmailInConfig) {
		t.Errorf("fatal error %v doesn't wrap ErrNoEmailInConfig", fatal.Error)
	}
	if polls := fake.count(util.ReceiveMessagesURLGoogle); polls != 0 {
		t.Errorf("polled %d times with a config without email", polls)
	}
}

func TestConnectWithoutEmailInConfigRecovers(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, 20*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	withEmail := configWithEmail(t, "user@example.com")
	withoutEmail := configWithEmail(t, "")
	fake.handle(util.ConfigURL, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			return withoutEmail(req, n)
		}
		return withEmail(req, n)
	})
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondOpenStream(req)
	})
	cli, rec := newTestGoogleClient(t, fake)
	// The long polling goroutine may still log after the test ended.
	cli.Logger = zerolog.Nop()
	if err := cli.FetchConfig(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cli.ConnectWithAuthRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer cli.Disconnect()
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Errorf("got %d ListenFatalError events although the email came back", n)
	}
}

func assertExhausted(t *testing.T, rec *eventRecorder) *events.ListenFatalError {
	t.Helper()
	var fatal *events.ListenFatalError
	for _, e := range rec.snapshot() {
		if f, ok := e.(*events.ListenFatalError); ok {
			if fatal != nil {
				t.Error("got more than one ListenFatalError")
			}
			fatal = f
		}
	}
	if fatal == nil {
		t.Fatal("no ListenFatalError")
	}
	if !errors.Is(fatal.Error, ErrAuthRecoveryExhausted) {
		t.Errorf("fatal error %v doesn't wrap ErrAuthRecoveryExhausted", fatal.Error)
	}
	return fatal
}

// A recovery that was queued behind another one when the client was disconnected must not run afterwards:
// it would install a token (or cookies) into the session that comes next.
func TestQueuedRecoveryDoesNotRunAfterDisconnect(t *testing.T) {
	fake := newFakeGoogle(t)
	started := make(chan struct{})
	release := make(chan struct{})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			close(started)
			<-release
		}
		return refreshOK(t, "token-"+strconv.Itoa(n))(req, n)
	})
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, _ := newTestGoogleClient(t, fake)

	first := make(chan authRefreshResult, 1)
	go func() { first <- cli.refreshAfterAuthRejection(context.Background()) }()
	<-started
	queued := make(chan authRefreshResult, 1)
	go func() { queued <- cli.refreshAfterAuthRejection(context.Background()) }()
	// Let the second recovery read the session and wait for the first one.
	time.Sleep(20 * time.Millisecond)
	cli.Disconnect()
	// The next session starts with fresh credentials.
	cli.AuthData.lock.Lock()
	cli.AuthData.TachyonAuthToken = []byte("next-session-token")
	cli.AuthData.lock.Unlock()
	cli.authFailures.resetSession(false)
	close(release)

	if res := <-first; !res.stale {
		t.Errorf("recovery in flight during disconnect returned %+v, want stale", res)
	}
	if res := <-queued; !res.stale {
		t.Errorf("queued recovery returned %+v, want stale", res)
	}
	if got := fake.count(util.RegisterRefreshURL); got != 1 {
		t.Errorf("token refreshed %d times, want only the one in flight", got)
	}
	if got := string(cli.AuthData.tachyonToken()); got != "next-session-token" {
		t.Errorf("token %q replaced the next session's", got)
	}
	if got := fake.count(util.ConfigURL); got != 0 {
		t.Errorf("config probed %d times after disconnect", got)
	}
}
