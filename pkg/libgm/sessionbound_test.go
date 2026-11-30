package libgm

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

// Finding 3: a SESSION_COOKIE_INVALID rejection of cookies that a successful rotation replaced says nothing
// about the new cookies, so a generic 401 of the new cookies must not confirm it through the fast path.
func TestRejectionOfRotatedCookiesDoesNotConfirmNewOnes(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 5*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
		}
		return respondUnauthorized(req)
	})
	// The first rotation works and replaces the cookies; later ones are rejected, so they stay the same.
	fake.handle(util.RotateCookiesURL, func(req *http.Request, n int) *http.Response {
		if n == 1 {
			return rotatingCookie(req, n)
		}
		return respond(req, http.StatusForbidden, "text/plain", nil)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, "text/plain", nil)
	})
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

// The give-up of a Google account session names the cookie version Google rejected, so the bridge can check
// that the session still has those cookies before dropping them.
func TestConfirmedCookieRejectionNamesCookieVersion(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	withCookieConfirmation(t, 5*time.Millisecond)
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusUnauthorized, ContentTypePBLite, invalidSessionCookieBody)
	})
	fake.handle(util.RegisterRefreshURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, "text/plain", nil)
	})
	cli, rec := newTestGoogleClient(t, fake)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
	fatal := assertExhausted(t, rec)
	var rejected *CookiesRejectedError
	if !errors.As(fatal.Error, &rejected) {
		t.Fatalf("fatal error %v doesn't name the rejected cookies", fatal.Error)
	} else if rejected.Version != cli.AuthData.CookiesVersion() {
		t.Errorf("rejected cookie version %d, session has %d", rejected.Version, cli.AuthData.CookiesVersion())
	}
}

// Finding 5: a long polling loop registered before Disconnect stops when it starts after it, instead of
// polling (and retrying) on its own.
func TestListenerRegisteredBeforeDisconnectDoesNotPoll(t *testing.T) {
	fake := newFakeGoogle(t)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusInternalServerError, "text/plain", nil)
	})
	cli, _ := newTestGoogleClient(t, fake)
	listener := cli.newListener()
	cli.Disconnect()
	done := make(chan struct{})
	go func() {
		cli.doLongPoll(context.Background(), listener, true, false, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a long polling loop that started after Disconnect kept running")
	}
	if got := fake.count(util.ReceiveMessagesURLGoogle); got != 0 {
		t.Errorf("polled %d times after Disconnect", got)
	}
}

// Finding 5: the wait before retrying a failed poll ends when the context is cancelled.
func TestLongPollRetryWaitHonoursCancellation(t *testing.T) {
	fake := newFakeGoogle(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		cancel()
		return respond(req, http.StatusInternalServerError, "text/plain", nil)
	})
	cli, _ := newTestGoogleClient(t, fake)
	done := make(chan struct{})
	go func() {
		cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the retry wait ignored the cancelled context")
	}
}

// Finding 5: a postConnect delayed past a disconnect doesn't send acks or GET_UPDATES with the old session.
func TestPostConnectAfterDisconnectSendsNothing(t *testing.T) {
	old := postConnectDelay
	postConnectDelay = time.Millisecond
	t.Cleanup(func() { postConnectDelay = old })
	fake := newFakeGoogle(t)
	cli, _ := newTestGoogleClient(t, fake)
	cli.sessionHandler.queueMessageAck("message-id")
	gen := cli.sessionGen.Load()
	cli.Disconnect()
	cli.postConnect(withSessionGen(context.Background(), gen))
	if got := fake.count(util.SendMessageURLGoogle) + fake.count(util.AckMessagesURLGoogle); got != 0 {
		t.Errorf("sent %d requests after the session ended", got)
	}
}

// Finding 5: a request rejected after its session ended doesn't start a recovery for the next session.
func TestLateRequestRejectionDoesNotRecoverNextSession(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, time.Hour)
	fake := newFakeGoogle(t)
	var cli *Client
	fake.handle(util.SendMessageURLGoogle, func(req *http.Request, n int) *http.Response {
		// The session ends (and a new one starts) while the request is in flight.
		cli.Disconnect()
		cli.authFailures.resetSession(false)
		return respondUnauthorized(req)
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, _ = newTestGoogleClient(t, fake)
	_ = cli.UpdateSettings(context.Background(), &gmproto.SettingsUpdateRequest{})
	if got := fake.count(util.RegisterRefreshURL) + fake.count(util.RotateCookiesURL) + fake.count(util.ConfigURL); got != 0 {
		t.Errorf("a late rejection sent %d recovery requests for the next session", got)
	}
	if got := fake.count(util.SendMessageURLGoogle); got != 1 {
		t.Errorf("request sent %d times, want 1", got)
	}
}

// Third review, finding 1: a ping recovery that passed its stop check before Disconnect (or a late caller
// that still holds the client) can't make a disconnected or replaced client poll again. Reconnect only
// replaces the connection of a connected client in the session generation the caller belongs to.
func TestReconnectAfterDisconnectDoesNotPoll(t *testing.T) {
	fake := newFakeGoogle(t)
	polled := make(chan struct{}, 16)
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		polled <- struct{}{}
		return respond(req, http.StatusInternalServerError, "text/plain", nil)
	})
	waitPoll := func(want bool, what string) {
		t.Helper()
		select {
		case <-polled:
			if !want {
				t.Fatalf("polled %s", what)
			}
		case <-time.After(300 * time.Millisecond):
			if want {
				t.Fatalf("didn't poll %s", what)
			}
		}
	}
	cli, _ := newTestGoogleClient(t, fake)
	if err := cli.connect(t.Context(), cli.sessionGen.Load()); err != nil {
		t.Fatal(err)
	}
	waitPoll(true, "after connecting")
	// What the ping recovery of the connection holds: a context bound to its session generation.
	recoveryCtx := withSessionGen(t.Context(), cli.sessionGen.Load())
	if err := cli.Reconnect(recoveryCtx); err != nil {
		t.Fatalf("reconnecting a connected client failed: %v", err)
	}
	waitPoll(true, "after reconnecting a connected client")

	cli.Disconnect()
	if err := cli.Reconnect(recoveryCtx); !errors.Is(err, ErrClientDisconnected) {
		t.Errorf("stale recovery reconnect returned %v, want ErrClientDisconnected", err)
	}
	waitPoll(false, "after a stale recovery reconnected a disconnected client")
	if err := cli.Reconnect(context.Background()); !errors.Is(err, ErrClientDisconnected) {
		t.Errorf("reconnect of a disconnected client returned %v, want ErrClientDisconnected", err)
	}
	waitPoll(false, "after reconnecting a disconnected client")
}

// Third review, finding 4: the give-up counters are about one version of the cookies. A rotation starts them
// over (the backoff keeps growing), so failures of the replaced cookies can't spend the new ones' budget.
func TestAuthFailureTrackerStartsOverWhenCookiesChange(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second}, 3, 10*time.Minute, 30*time.Minute)
	var tr authFailureTracker
	start := time.Now()
	tr.cookiesSeen(0, 1)
	for i := 0; i < 3; i++ {
		tr.record(0, start.Add(time.Duration(i)*time.Minute), authFailureRefreshRejected)
	}
	tr.cookiesSeen(0, 2)
	now := start.Add(authGiveUpWindow)
	giveUp, backoff, _ := tr.record(0, now, authFailureRejected)
	if giveUp {
		t.Fatal("gave up on new cookies over the failures of the replaced ones")
	} else if backoff != 3*time.Second {
		t.Errorf("backoff %s after a rotation, want it to keep growing", backoff)
	}
	if failures, rejections, first := tr.snapshot(); failures != 1 || rejections != 0 || !first.Equal(now) {
		t.Errorf("after a rotation: %d failures, %d rejections since %s, want 1, 0 since %s", failures, rejections, first, now)
	}
}

// Third review, finding 4: a late 401 of cookies that were replaced while the request was in flight doesn't
// make the client give up at the hard deadline (naming the new cookies, which the recovery just confirmed).
func TestLateRejectionOfReplacedCookiesDoesNotGiveUp(t *testing.T) {
	withAuthTimings(t, []time.Duration{time.Millisecond}, 3, time.Hour, 50*time.Millisecond)
	fake := newFakeGoogle(t)
	var cli *Client
	fake.handle(util.ReceiveMessagesURLGoogle, func(req *http.Request, n int) *http.Response {
		switch {
		case n < 4:
			return respondUnauthorized(req)
		case n == 4:
			// Past the hard deadline, and the cookies rotate while this poll is in flight.
			time.Sleep(60 * time.Millisecond)
			cli.AuthData.SetCookies(map[string]string{"SID": "sid", "SAPISID": "sapisid", "__Secure-1PSIDTS": "rotated"})
			return respondUnauthorized(req)
		default:
			return respond(req, http.StatusInternalServerError, "text/plain", nil)
		}
	})
	fake.handle(util.RotateCookiesURL, func(req *http.Request, n int) *http.Response {
		return respond(req, http.StatusForbidden, "text/plain", nil)
	})
	fake.handle(util.RegisterRefreshURL, refreshOK(t, "new-token"))
	fake.handle(util.ConfigURL, configWithEmail(t, "user@example.com"))
	cli, rec := newTestGoogleClient(t, fake)
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	cli.doLongPoll(ctx, cli.newListener(), true, false, nil)
	if got := fake.count(util.ReceiveMessagesURLGoogle); got < 5 {
		t.Errorf("polled %d times, want the loop to keep polling after the late rejection", got)
	}
	if n := rec.countOf(isEvent[*events.ListenFatalError]); n != 0 {
		t.Fatalf("got %d ListenFatalError events, want none", n)
	}
}
