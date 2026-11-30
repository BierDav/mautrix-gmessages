package libgm

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

// ErrAuthRecovering wraps the error of a request Google rejected as unauthenticated while the client
// refreshes its credentials and retries. It's sent in a ListenTemporaryError event.
var ErrAuthRecovering = errors.New("google rejected the credentials, refreshing them and retrying")

// ErrAuthRecoveryExhausted wraps the last error when Google kept rejecting the credentials and the refreshes
// for longer than the bounded recovery allows. It's sent in a ListenFatalError event and means the session
// is logged out: the cookies (or, without a Google account, the pairing) need to be replaced.
var ErrAuthRecoveryExhausted = errors.New("google kept rejecting the credentials, the session is logged out")

// ErrNoEmailInConfig means that Google's config for a Google account session had no account email, which
// happens when the cookies are signed out. It's checked with the bounded recovery before the client gives up
// (wrapped in ErrAuthRecoveryExhausted).
var ErrNoEmailInConfig = errors.New("no account email in config")

// How the client reacts to Google rejecting its credentials (HTTP 401/403 or the "invalid authentication
// credentials" error). A single rejection is not proof that the session is gone: Google sometimes rejects a
// request while it rotates the cookies of the session they came from. So the client refreshes what it can
// (cookie rotation, tachyon token, config probe) and retries with backoff, and only declares the session
// logged out once the refresh itself has been rejected repeatedly over a bounded window.
// These are variables so that tests can shorten them.
var (
	// authRetryBackoff is the wait before the n-th retry; the last value repeats.
	authRetryBackoff = []time.Duration{
		5 * time.Second, 15 * time.Second, 30 * time.Second,
		1 * time.Minute, 2 * time.Minute, 3 * time.Minute,
	}
	// The client gives up when the refresh was rejected authGiveUpRejections times and the first failure was
	// at least authGiveUpRejectedWindow ago...
	authGiveUpRejections     = 3
	authGiveUpRejectedWindow = 10 * time.Minute
	// ...or, whatever the refresh says, when requests have been rejected for authGiveUpWindow
	// (at least authGiveUpRejections times), so a session that refreshes fine but is never accepted
	// doesn't retry forever.
	authGiveUpWindow = 30 * time.Minute
	// minAuthRefreshInterval collapses the refreshes of requests that are rejected at the same time.
	minAuthRefreshInterval = 20 * time.Second
)

// authFailureTracker counts consecutive authentication failures and decides when to give up.
type authFailureTracker struct {
	lock         sync.Mutex
	failures     int
	rejections   int
	firstFailure time.Time
}

// record registers a failure at now. rejected is whether the credential refresh was rejected as well.
// It returns whether to give up and, if not, how long to wait before retrying.
func (t *authFailureTracker) record(now time.Time, rejected bool) (giveUp bool, backoff time.Duration) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if t.failures == 0 {
		t.firstFailure = now
	}
	t.failures++
	if rejected {
		t.rejections++
	}
	elapsed := now.Sub(t.firstFailure)
	giveUp = (t.rejections >= authGiveUpRejections && elapsed >= authGiveUpRejectedWindow) ||
		(t.failures >= authGiveUpRejections && elapsed >= authGiveUpWindow)
	backoff = authRetryBackoff[min(t.failures, len(authRetryBackoff))-1]
	return
}

// reset forgets all failures. It returns whether there were any.
func (t *authFailureTracker) reset() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	hadFailures := t.failures > 0
	t.failures = 0
	t.rejections = 0
	t.firstFailure = time.Time{}
	return hadFailures
}

func (t *authFailureTracker) snapshot() (failures, rejections int, firstFailure time.Time) {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.failures, t.rejections, t.firstFailure
}

// authRefreshResult is the outcome of one credential refresh after a rejection.
type authRefreshResult struct {
	// rejected is set when Google rejected the refreshed credentials themselves.
	rejected bool
	// fatal is set when the refresh showed that the pairing no longer exists, which no retry can fix.
	fatal error
	// err is any other error, e.g. a network or server error.
	err error
	// cached is set when this is the result of an earlier refresh, shared with a caller that came too soon
	// after it to refresh again.
	cached bool
}

func (r authRefreshResult) ok() bool {
	return !r.rejected && r.fatal == nil && r.err == nil
}

// isAuthRejection reports whether err means Google didn't accept the request's credentials.
func isAuthRejection(err error) bool {
	if errors.Is(err, events.ErrInvalidCredentials) {
		return true
	}
	var httpErr events.HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Resp.StatusCode == http.StatusUnauthorized || httpErr.Resp.StatusCode == http.StatusForbidden
	}
	return false
}

// refreshAfterAuthRejection refreshes the credentials after Google rejected a request: it asks Google to
// rotate the session cookies (best effort), forces a tachyon token refresh, and for Google accounts checks
// that the cookies are still signed in to an account. Concurrent and closely spaced calls share one refresh.
func (c *Client) refreshAfterAuthRejection(ctx context.Context) authRefreshResult {
	select {
	case c.authRefreshSem <- struct{}{}:
	case <-ctx.Done():
		return authRefreshResult{err: ctx.Err()}
	}
	defer func() { <-c.authRefreshSem }()
	if !c.lastAuthRefresh.IsZero() && time.Since(c.lastAuthRefresh) < minAuthRefreshInterval {
		res := c.lastAuthRefreshResult
		res.cached = true
		return res
	}
	res := c.doRefreshAfterAuthRejection(ctx)
	c.lastAuthRefresh = time.Now()
	c.lastAuthRefreshResult = res
	return res
}

func (c *Client) doRefreshAfterAuthRejection(ctx context.Context) (res authRefreshResult) {
	log := zerolog.Ctx(ctx)
	if c.AuthData.IsGoogleAccount() && c.AuthData.HasCookies() {
		if err := c.RotateCookies(ctx); err != nil {
			// Only a hint: the tachyon refresh and the config probe below decide.
			log.Debug().Err(err).Msg("Failed to rotate Google cookies after an authentication error")
		}
	}
	if err := c.refreshAuthTokenOpts(ctx, nil, true); err != nil {
		switch {
		case errors.Is(err, events.ErrRequestedEntityNotFound):
			res.fatal = err
		case isFatalRefreshError(err):
			res.rejected = true
			res.err = err
		default:
			res.err = err
		}
		log.Warn().Err(err).Bool("rejected", res.rejected).Msg("Failed to refresh auth token after an authentication error")
		return
	}
	if c.AuthData.IsGoogleAccount() {
		// fetchConfig rather than FetchConfig: this can run concurrently with users of c.Config.
		if config, err := c.fetchConfig(ctx); err != nil {
			res.rejected = isAuthRejection(err)
			res.err = err
			log.Warn().Err(err).Bool("rejected", res.rejected).Msg("Failed to fetch config after an authentication error")
			return
		} else if config.GetDeviceInfo().GetEmail() == "" {
			res.rejected = true
			res.err = ErrNoEmailInConfig
			log.Warn().Msg("Config has no account email after an authentication error, the cookies may be signed out")
			return
		}
		c.verifyAccount.Store(false)
	}
	log.Info().Msg("Refreshed credentials after an authentication error")
	return
}

// handleListenAuthFailure handles Google rejecting the long polling request or its token refresh. It
// refreshes the credentials and returns true after waiting out the backoff if the long polling loop should
// retry, or false if it should stop (after sending ListenFatalError if the session is gone). listenID is the
// loop's ID: once the loop was stopped (e.g. by Disconnect), it returns false without sending events.
func (c *Client) handleListenAuthFailure(ctx context.Context, listenID int64, loggedIn, background bool, cause error) bool {
	log := zerolog.Ctx(ctx)
	res := c.refreshAfterAuthRejection(ctx)
	if c.listenID.Load() != listenID {
		log.Debug().Msg("Long polling was stopped while refreshing credentials")
		return false
	}
	if res.fatal != nil {
		log.Err(res.fatal).Msg("Pairing is gone, not retrying")
		if loggedIn {
			c.triggerEvent(&events.ListenFatalError{Error: res.fatal})
		}
		return false
	}
	// A cached result is a refresh that was already counted, so only fresh rejections count toward giving up.
	giveUp, backoff := c.authFailures.record(time.Now(), res.rejected && !res.cached)
	failures, rejections, firstFailure := c.authFailures.snapshot()
	if giveUp {
		log.Error().
			Err(cause).
			Int("failures", failures).
			Int("refresh_rejections", rejections).
			Time("first_failure", firstFailure).
			Msg("Google kept rejecting the credentials, giving up")
		if loggedIn {
			c.triggerEvent(&events.ListenFatalError{Error: fmt.Errorf("%w: %w", ErrAuthRecoveryExhausted, cause)})
		}
		return false
	}
	log.Warn().
		Err(cause).
		Int("failures", failures).
		Int("refresh_rejections", rejections).
		Bool("refresh_ok", res.ok()).
		Stringer("retry_in", backoff).
		Msg("Google rejected the credentials, retrying after refreshing them")
	if loggedIn {
		c.triggerEvent(&events.ListenTemporaryError{Error: fmt.Errorf("%w: %w", ErrAuthRecovering, cause)})
	}
	if background {
		return false
	}
	select {
	case <-time.After(backoff):
		return c.listenID.Load() == listenID
	case <-ctx.Done():
		return false
	}
}
