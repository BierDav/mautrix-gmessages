package libgm

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// waitUntil fails the test if cond doesn't become true within 10 seconds.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func isAuthRecovering(evt any) bool {
	temp, ok := evt.(*events.ListenTemporaryError)
	return ok && errors.Is(temp.Error, ErrAuthRecovering)
}

// relogin does what the bridge does after the client gave up and the user logs in again with new cookies:
// invalidateSession disconnects the client and drops the cookies, and the login sets the new cookies on the
// same client, fetches the config and connects it (doOverrideLogin).
func relogin(t *testing.T, cli *Client) {
	t.Helper()
	cli.Disconnect()
	cli.AuthData.SetCookies(nil)
	cli.AuthData.SetCookies(map[string]string{"SID": "new-sid", "SAPISID": "new-sapisid", "__Secure-1PSIDTS": "new-psidts"})
	if err := cli.FetchConfig(context.Background()); err != nil {
		t.Fatalf("failed to fetch config after logging in again: %v", err)
	}
	if email := cli.Config.GetDeviceInfo().GetEmail(); email != "user@example.com" {
		t.Fatalf("config after logging in again has email %q", email)
	}
	if err := cli.Connect(context.Background()); err != nil {
		t.Fatalf("failed to connect after logging in again: %v", err)
	}
}

// Logging in again after the client gave up on a config without account email must start with a clean
// slate: the new cookies are polled with, not dropped at once because the old session spent its budget.
func TestReloginAfterNoEmailGiveUpConnects(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, 20*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	var signedIn atomic.Bool
	withEmail, withoutEmail := configWithEmail(t, "user@example.com"), configWithEmail(t, "")
	fake.handle(util.ConfigURL, func(req *http.Request, n int) *http.Response {
		if signedIn.Load() {
			return withEmail(req, n)
		}
		return withoutEmail(req, n)
	})
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondOpenStream(req)
	})
	cli, rec := newTestGoogleClient(t, fake)
	cli.Logger = zerolog.Nop()
	if err := cli.FetchConfig(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cli.ConnectWithAuthRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	fatal := rec.waitFor(t, "ListenFatalError", isEvent[*events.ListenFatalError]).(*events.ListenFatalError)
	if !errors.Is(fatal.Error, ErrNoEmailInConfig) {
		t.Fatalf("first session gave up with %v, want ErrNoEmailInConfig", fatal.Error)
	}

	// A refresh result shared from the old session (it was rejected) mustn't be reused either.
	minAuthRefreshInterval = time.Hour
	signedIn.Store(true)
	relogin(t, cli)
	defer cli.Disconnect()
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 1 {
		t.Errorf("got %d ListenFatalError events, want only the one before logging in again", n)
	}
	if polls := fake.count(util.ReceiveMessagesURLGoogle); polls == 0 {
		t.Error("never polled after logging in again")
	}
}

// After logging in again, a single 403 is retried like in any new session instead of being fatal at once.
func TestReloginAfterGiveUpSurvivesOne403(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, 20*time.Millisecond, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	cli, rec := newTestGoogleClient(t, fake)
	cli.Logger = zerolog.Nop()
	if cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil) {
		t.Fatal("first session didn't give up")
	}
	assertExhausted(t, rec)

	var polls atomic.Int32
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		if polls.Add(1) == 1 {
			return respond(req, http.StatusForbidden, ContentTypePBLite, []byte(`[7,"The caller does not have permission"]`))
		}
		return respondOpenStream(req)
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	relogin(t, cli)
	defer cli.Disconnect()
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 1 {
		t.Errorf("got %d ListenFatalError events, want only the one before logging in again", n)
	}
}

// A refresh result is only shared within one session.
func TestAuthRefreshResultIsNotSharedAcrossSessions(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	minAuthRefreshInterval = time.Hour
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respondUnauthorized(req)
	})
	cli, _ := newTestGoogleClient(t, fake)
	if res := cli.refreshAfterAuthRejection(context.Background()); !res.rejected || res.cached {
		t.Fatalf("first refresh %+v, want a fresh rejection", res)
	}
	if res := cli.refreshAfterAuthRejection(context.Background()); !res.cached {
		t.Fatalf("second refresh in the same session %+v, want the shared result", res)
	}
	cli.Disconnect()
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	if res := cli.refreshAfterAuthRejection(context.Background()); !res.ok() || res.cached {
		t.Fatalf("refresh after disconnecting %+v, want a fresh successful one", res)
	}
	if n := fake.count(util.RegisterRefreshURL); n != 2 {
		t.Errorf("refreshed %d times, want 2", n)
	}
}

// Checks that end in a network error or a 5xx say nothing about the credentials, so they never lead to
// giving up, however long they last.
func TestAuthRecoveryDoesNotGiveUpOnUnconfirmedChecks(t *testing.T) {
	unavailable := func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusServiceUnavailable, "text/html", []byte("<html>Service unavailable</html>"))
	}
	cases := []struct {
		name         string
		accountCheck bool
		refresh      func(t *testing.T) func(req *http.Request, n int) *http.Response
		config       func(t *testing.T) func(req *http.Request, n int) *http.Response
		counted      string
	}{
		{"no email, config 503", true, func(t *testing.T) func(*http.Request, int) *http.Response { return refreshOK(t, "new-token") }, func(*testing.T) func(*http.Request, int) *http.Response { return unavailable }, util.ConfigURL},
		{"no email, refresh 503", true, func(*testing.T) func(*http.Request, int) *http.Response { return unavailable }, nil, util.RegisterRefreshURL},
		{"poll 401, refresh 503", false, func(*testing.T) func(*http.Request, int) *http.Response { return unavailable }, nil, util.RegisterRefreshURL},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Millisecond, time.Millisecond)
			fake := newFakeGoogle(t)
			fake.handle(util.RegisterRefreshURL, c.refresh(t))
			if c.config != nil {
				fake.handle(util.ConfigURL, c.config(t))
			}
			fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
				return respondUnauthorized(req)
			})
			cli, rec := newTestGoogleClient(t, fake)
			cli.Logger = zerolog.Nop()
			if c.accountCheck {
				cli.authFailures.resetSession(true)
			}
			done := make(chan bool, 1)
			go func() { done <- cli.doLongPoll(context.Background(), cli.newListener(), true, false, nil) }()
			waitUntil(t, "repeated checks", func() bool { return fake.count(c.counted) >= 10 })
			cli.closeLongPolling()
			<-done
			if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
				t.Errorf("gave up %d times although Google never rejected the credentials", n)
			}
			if failures, rejections, _ := cli.authFailures.snapshot(); failures != 0 || rejections != 0 {
				t.Errorf("unconfirmed checks counted %d failures and %d rejections", failures, rejections)
			}
			if c.accountCheck {
				if polls := fake.count(util.ReceiveMessagesURLGoogle); polls != 0 {
					t.Errorf("polled %d times before the account was confirmed", polls)
				}
			}
		})
	}
}

// An account check that finds the email again isn't a failure: no error state, no backoff.
func TestAccountCheckSuccessIsNotAFailure(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Hour}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	withEmail, withoutEmail := configWithEmail(t, "user@example.com"), configWithEmail(t, "")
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
	cli.Logger = zerolog.Nop()
	if err := cli.FetchConfig(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := cli.ConnectWithAuthRecovery(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer cli.Disconnect()
	// With an hour of backoff, this only arrives in time if the check didn't wait.
	rec.waitFor(t, "ListenRecovered", isEvent[*events.ListenRecovered])
	if n := rec.countOf(isAuthRecovering); n != 0 {
		t.Errorf("got %d auth recovering errors for a check that succeeded", n)
	}
	if n := rec.countOf(isEvent[*events.ListenTemporaryError]); n != 0 {
		t.Errorf("got %d temporary errors for a check that succeeded", n)
	}
	if cli.authFailures.needsAccountCheck() {
		t.Error("account check still pending after the email came back")
	}
}

func TestAuthFailureTrackerUnconfirmedAndSessionReset(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}, 3, time.Minute, time.Minute)
	var tr authFailureTracker
	start := time.Now()
	for i := 0; i < 10; i++ {
		giveUp, backoff, stale := tr.record(0, start.Add(time.Duration(i)*time.Hour), authFailureUnconfirmed)
		if giveUp || stale {
			t.Fatalf("unconfirmed check %d: giveUp=%v stale=%v", i+1, giveUp, stale)
		}
		// Unconfirmed checks still back off further.
		if want := []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}[min(i, 2)]; backoff != want {
			t.Errorf("unconfirmed check %d: backoff %s, want %s", i+1, backoff, want)
		}
	}
	if failures, _, firstFailure := tr.snapshot(); failures != 0 || !firstFailure.IsZero() {
		t.Errorf("unconfirmed checks counted %d failures starting at %s", failures, firstFailure)
	}

	for i := 0; i < 3; i++ {
		tr.record(0, start.Add(time.Duration(i)*time.Hour), authFailureRefreshRejected)
	}
	epoch := tr.currentEpoch()
	tr.resetSession(true)
	if !tr.needsAccountCheck() {
		t.Error("resetSession(true) didn't ask for an account check")
	}
	if _, _, stale := tr.record(epoch, start, authFailureRefreshRejected); !stale {
		t.Error("a check from before the reset was recorded")
	}
	tr.accountConfirmed(epoch)
	if !tr.needsAccountCheck() {
		t.Error("a check from before the reset confirmed the new session's account")
	}
	if giveUp, _, _ := tr.record(tr.currentEpoch(), start.Add(10*time.Hour), authFailureRefreshRejected); giveUp {
		t.Error("gave up on the first failure after a session reset")
	}
}
