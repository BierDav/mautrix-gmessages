package libgm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/proto"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
)

// ErrAuthRecovering wraps the error of a request Google rejected as unauthenticated while the client
// refreshes its credentials and retries. It's sent in a ListenTemporaryError event.
var ErrAuthRecovering = errors.New("google rejected the credentials, refreshing them and retrying")

// CookiesRejectedError is wrapped in the ErrAuthRecoveryExhausted error of a Google account session. Version
// is the AuthData.CookiesVersion that Google rejected: if the session has other cookies by the time the error
// is handled, they weren't rejected and must not be dropped.
type CookiesRejectedError struct {
	Version uint64
}

func (e *CookiesRejectedError) Error() string {
	return fmt.Sprintf("google rejected cookie version %d", e.Version)
}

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
	// A documented cookie rejection followed by a rejected rotation or refresh gets a shorter confirmation.
	cookieRejectionConfirmation = 25 * time.Second
)

// authFailureKind is what one check after a rejection showed.
type authFailureKind int

const (
	// authFailureRejected: Google rejected a request (HTTP 401/403), but the refresh after it worked or was
	// already counted. It counts toward the time-only give-up rule.
	authFailureRejected authFailureKind = iota
	// authFailureRefreshRejected: Google rejected the refresh too (401/403, or a config without account email).
	// It counts toward both give-up rules.
	authFailureRefreshRejected
	// authFailureCookieRejected: a 401 with SESSION_COOKIE_INVALID, and the recovery in the same check was
	// rejected conclusively (see authRefreshResult.conclusive).
	authFailureCookieRejected
	// authFailureUnconfirmed: the check couldn't reach a verdict (a network error, a 5xx, or nothing new since
	// the last check). It only lengthens the backoff: it neither spends the give-up budget nor starts the
	// give-up window, because deleting cookies Google never rejected is worse than retrying.
	authFailureUnconfirmed
)

// authFailureTracker counts consecutive authentication failures and decides when to give up. It belongs to one
// session: resetSession (on connect and disconnect) forgets everything and starts a new epoch, so that a check
// that started before can't count toward the new session. The give-up counters and windows are about one
// version of the cookies: cookiesSeen starts them over when the cookies change. A session-wide deadline
// (sessionFailures and friends) bounds the retries across cookie changes, so a session whose cookies change on
// every check while Google keeps rejecting it still gives up.
type authFailureTracker struct {
	lock                 sync.Mutex
	failures             int
	rejections           int
	firstFailure         time.Time
	firstCookieRejection time.Time
	// attempts is the number of checks since the credentials last worked, which sets the backoff. Unlike the
	// give-up counters it survives cookie changes, so a session whose cookies change on every check still
	// backs off.
	attempts int
	// cookieVersion is the AuthData cookie version that the give-up counters are about.
	cookieVersion uint64
	// The session-wide counters survive cookie changes and start over only when a request is accepted (reset)
	// or the session is replaced (resetSession). sessionRejections only counts checks whose recovery itself
	// Google rejected (the token refresh or the config probe got a 401/403), and sessionFailures every counted
	// failure, for the same two give-up rules as the per-version counters.
	sessionFailures     int
	sessionRejections   int
	sessionFirstFailure time.Time
	// verifyAccount is set when the session was connected with a config that had no account email. The long
	// polling loop then confirms the session with the bounded auth recovery before it polls.
	verifyAccount bool
	epoch         uint64
}

// record is recordCheck for a check whose rejections, if any, were rejections of the recovery itself.
func (t *authFailureTracker) record(epoch uint64, now time.Time, kind authFailureKind) (giveUp bool, backoff time.Duration, stale bool) {
	return t.recordCheck(epoch, now, kind, kind == authFailureRefreshRejected || kind == authFailureCookieRejected)
}

// recordCheck registers a failure of the given kind at now for the session epoch. recoveryRejected is whether
// Google rejected the recovery itself (authRefreshResult.conclusive). It returns whether to give up and, if
// not, how long to wait before retrying. stale is set (and nothing recorded) if the session was reset since
// epoch.
func (t *authFailureTracker) recordCheck(epoch uint64, now time.Time, kind authFailureKind, recoveryRejected bool) (giveUp bool, backoff time.Duration, stale bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if epoch != t.epoch {
		return false, 0, true
	}
	t.attempts++
	if kind != authFailureUnconfirmed {
		if t.failures == 0 {
			t.firstFailure = now
		}
		t.failures++
		if kind == authFailureRefreshRejected || kind == authFailureCookieRejected {
			t.rejections++
		}
		if t.sessionFailures == 0 {
			t.sessionFirstFailure = now
		}
		t.sessionFailures++
		if recoveryRejected && (kind == authFailureRefreshRejected || kind == authFailureCookieRejected) {
			t.sessionRejections++
		}
		giveUp = exceedsGiveUpWindows(t.failures, t.rejections, now.Sub(t.firstFailure)) ||
			exceedsGiveUpWindows(t.sessionFailures, t.sessionRejections, now.Sub(t.sessionFirstFailure))
	}
	backoff = authRetryBackoff[min(t.attempts, len(authRetryBackoff))-1]
	if kind == authFailureRejected {
		// The recovery worked, so the cookies weren't rejected conclusively: start the confirmation over.
		t.firstCookieRejection = time.Time{}
	}
	if kind == authFailureCookieRejected {
		if t.firstCookieRejection.IsZero() {
			t.firstCookieRejection = now
		}
		remaining := cookieRejectionConfirmation - now.Sub(t.firstCookieRejection)
		giveUp = giveUp || remaining <= 0
		if remaining > 0 {
			backoff = remaining
		}
	}
	return
}

func exceedsGiveUpWindows(failures, rejections int, elapsed time.Duration) bool {
	return (rejections >= authGiveUpRejections && elapsed >= authGiveUpRejectedWindow) ||
		(failures >= authGiveUpRejections && elapsed >= authGiveUpWindow)
}

// reset forgets all failures after the credentials were accepted. It returns whether there were any.
func (t *authFailureTracker) reset() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	hadFailures := t.attempts > 0
	t.failures = 0
	t.rejections = 0
	t.attempts = 0
	t.firstFailure = time.Time{}
	t.firstCookieRejection = time.Time{}
	t.resetSessionDeadlineLocked()
	return hadFailures
}

// resetSession forgets everything about the previous session (failures, the account check, cached refresh
// results, see currentEpoch) for a new connection or credentials. verifyAccount is whether the new session
// must confirm its account before polling.
func (t *authFailureTracker) resetSession(verifyAccount bool) {
	t.lock.Lock()
	defer t.lock.Unlock()
	t.failures = 0
	t.rejections = 0
	t.attempts = 0
	t.firstFailure = time.Time{}
	t.firstCookieRejection = time.Time{}
	t.resetSessionDeadlineLocked()
	t.verifyAccount = verifyAccount
	t.epoch++
}

func (t *authFailureTracker) resetSessionDeadlineLocked() {
	t.sessionFailures = 0
	t.sessionRejections = 0
	t.sessionFirstFailure = time.Time{}
}

// cookiesSeen starts the per-version give-up counters and windows (including the cookie rejection
// confirmation) over if the cookies changed since they started: those failures only add up when they were
// about the same cookies. The session-wide deadline stays, so cookies that change on every check can't keep
// the client retrying forever.
func (t *authFailureTracker) cookiesSeen(epoch, version uint64) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if epoch == t.epoch && version != t.cookieVersion {
		t.cookieVersion = version
		t.failures = 0
		t.rejections = 0
		t.firstFailure = time.Time{}
		t.firstCookieRejection = time.Time{}
	}
}

// cookieConfirmationPending reports whether a cookie rejection is waiting to be confirmed.
func (t *authFailureTracker) cookieConfirmationPending() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	return !t.firstCookieRejection.IsZero()
}

func (t *authFailureTracker) currentEpoch() uint64 {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.epoch
}

func (t *authFailureTracker) needsAccountCheck() bool {
	t.lock.Lock()
	defer t.lock.Unlock()
	return t.verifyAccount
}

// accountConfirmed clears the account check if the session is still the one of epoch.
func (t *authFailureTracker) accountConfirmed(epoch uint64) {
	t.lock.Lock()
	defer t.lock.Unlock()
	if epoch == t.epoch {
		t.verifyAccount = false
	}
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
	// conclusive is set when Google rejected the recovery itself: the token refresh or the config probe got a
	// 401/403, or the cookie rotation was rejected and the config had no account email. A rejected rotation
	// alone isn't conclusive, since the refresh and probe after it can still work.
	conclusive bool
	// stale is set when the client was disconnected or reconnected since the recovery was requested, so its
	// result belongs to an old session and nothing was changed.
	stale bool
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
	return errors.Is(err, events.ErrInvalidCredentials) || isHTTPAuthRejection(err)
}

func isHTTPAuthRejection(err error) bool {
	var httpErr events.HTTPError
	if errors.As(err, &httpErr) && httpErr.Resp != nil {
		return httpErr.Resp.StatusCode == http.StatusUnauthorized || httpErr.Resp.StatusCode == http.StatusForbidden
	}
	return false
}

const errorInfoType = "type.googleapis.com/google.rpc.ErrorInfo"
const invalidSessionCookieReason = "SESSION_COOKIE_INVALID"

func isSessionCookieInvalid(err error) bool {
	var httpErr events.HTTPError
	if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.StatusCode != http.StatusUnauthorized {
		return false
	}
	contentType, _, _ := mime.ParseMediaType(httpErr.Resp.Header.Get("Content-Type"))
	if contentType == ContentTypeProtobuf {
		var status statuspb.Status
		if proto.Unmarshal(httpErr.Body, &status) != nil {
			return false
		}
		for _, detail := range status.GetDetails() {
			var info errdetails.ErrorInfo
			if detail.GetTypeUrl() == errorInfoType && detail.UnmarshalTo(&info) == nil && info.GetReason() == invalidSessionCookieReason {
				return true
			}
		}
		return false
	}

	// Google's protobuf JSON API encodes Status and ErrorInfo as positional arrays.
	var status []json.RawMessage
	if json.Unmarshal(httpErr.Body, &status) == nil && len(status) >= 3 {
		var details [][]json.RawMessage
		if json.Unmarshal(status[2], &details) != nil {
			return false
		}
		return slices.ContainsFunc(details, func(detail []json.RawMessage) bool {
			var typeURL string
			if len(detail) < 2 || json.Unmarshal(detail[0], &typeURL) != nil || typeURL != errorInfoType {
				return false
			}
			var fields []json.RawMessage
			if json.Unmarshal(detail[1], &fields) == nil && len(fields) > 0 {
				var reason string
				return json.Unmarshal(fields[0], &reason) == nil && reason == invalidSessionCookieReason
			}
			var payload []byte
			var info errdetails.ErrorInfo
			return json.Unmarshal(detail[1], &payload) == nil && proto.Unmarshal(payload, &info) == nil && info.GetReason() == invalidSessionCookieReason
		})
	}
	var response struct {
		Error struct {
			Details []struct {
				Type   string `json:"@type"`
				Reason string `json:"reason"`
			} `json:"details"`
		} `json:"error"`
	}
	if json.Unmarshal(httpErr.Body, &response) != nil {
		return false
	}
	for _, detail := range response.Error.Details {
		if detail.Type == errorInfoType && detail.Reason == invalidSessionCookieReason {
			return true
		}
	}
	return false
}

// refreshAfterAuthRejection refreshes the credentials after Google rejected a request: it asks Google to
// rotate the session cookies (best effort), forces a tachyon token refresh, and for Google accounts checks
// that the cookies are still signed in to an account. Concurrent and closely spaced calls share one refresh,
// but never across sessions: a result from before the last connect or disconnect isn't reused.
func (c *Client) refreshAfterAuthRejection(ctx context.Context) authRefreshResult {
	// Read the session before waiting: a recovery requested before a disconnect must not run against (and
	// store credentials into) the session that comes after it. A ctx bound to a session (such as the one of
	// the rejected request) is checked against that session.
	epoch := c.authFailures.currentEpoch()
	gen, err := c.requestGen(ctx)
	if err != nil {
		return authRefreshResult{err: ErrClientDisconnected, stale: true}
	}
	select {
	case c.authRefreshSem <- struct{}{}:
	case <-ctx.Done():
		return authRefreshResult{err: ctx.Err()}
	}
	defer func() { <-c.authRefreshSem }()
	if c.sessionGen.Load() != gen || c.authFailures.currentEpoch() != epoch {
		return authRefreshResult{err: ErrClientDisconnected, stale: true}
	}
	if c.lastAuthRefreshEpoch == epoch && !c.lastAuthRefresh.IsZero() && time.Since(c.lastAuthRefresh) < minAuthRefreshInterval {
		res := c.lastAuthRefreshResult
		res.cached = true
		return res
	}
	res := c.doRefreshAfterAuthRejection(withSessionGen(ctx, gen), gen)
	if res.stale {
		return res
	}
	c.lastAuthRefresh = time.Now()
	c.lastAuthRefreshResult = res
	c.lastAuthRefreshEpoch = epoch
	if res.ok() {
		// The config had the account email again (or this isn't a Google account session).
		c.authFailures.accountConfirmed(epoch)
	}
	return res
}

// doRefreshAfterAuthRejection runs the recovery steps for session generation gen, which ctx is bound to. It
// stops (stale) as soon as the session changes, so it never sends a request or stores credentials for the
// next session.
func (c *Client) doRefreshAfterAuthRejection(ctx context.Context, gen uint64) (res authRefreshResult) {
	log := zerolog.Ctx(ctx)
	stale := func(err error) bool {
		if errors.Is(err, ErrClientDisconnected) || c.sessionGen.Load() != gen {
			res = authRefreshResult{err: ErrClientDisconnected, stale: true}
			log.Debug().Msg("Session changed during credential recovery, dropping it")
			return true
		}
		return false
	}
	rotationRejected := false
	if c.AuthData.IsGoogleAccount() && c.AuthData.HasCookies() {
		if err := c.RotateCookies(ctx); err != nil {
			if stale(err) {
				return
			}
			rotationRejected = isHTTPAuthRejection(err)
			log.Debug().Err(err).Msg("Failed to rotate Google cookies after an authentication error")
		}
	}
	if stale(nil) {
		return
	}
	if err := c.refreshAuthTokenOpts(ctx, nil, true); err != nil {
		if stale(err) {
			return
		}
		res.conclusive = isHTTPAuthRejection(err)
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
	if stale(nil) {
		return
	}
	if c.AuthData.IsGoogleAccount() {
		// fetchConfig rather than FetchConfig: this can run concurrently with users of c.Config.
		if config, err := c.fetchConfig(ctx); err != nil {
			if stale(err) {
				return
			}
			res.rejected = isAuthRejection(err)
			res.conclusive = isHTTPAuthRejection(err)
			res.err = err
			log.Warn().Err(err).Bool("rejected", res.rejected).Msg("Failed to fetch config after an authentication error")
			return
		} else if config.GetDeviceInfo().GetEmail() == "" {
			res.rejected = true
			res.conclusive = rotationRejected
			res.err = ErrNoEmailInConfig
			log.Warn().Msg("Config has no account email after an authentication error, the cookies may be signed out")
			return
		}
	}
	log.Info().Msg("Refreshed credentials after an authentication error")
	return
}

// isCookieRejection reports whether cause rejected the session cookies of a Google account session: a 401
// with SESSION_COOKIE_INVALID or, while such a rejection waits for confirmation, any 401/403 (such as a
// rejected token refresh before the next poll).
func (c *Client) isCookieRejection(cause error) bool {
	return c.AuthData.IsGoogleAccount() &&
		(isSessionCookieInvalid(cause) || (isHTTPAuthRejection(cause) && c.authFailures.cookieConfirmationPending()))
}

// classifyAuthCheck says what a check after cause showed. accountCheck is set when cause is a config without
// account email rather than a rejected request.
func classifyAuthCheck(res authRefreshResult, accountCheck, invalidSessionCookie bool) authFailureKind {
	switch {
	case invalidSessionCookie && res.conclusive && !res.cached:
		return authFailureCookieRejected
	case res.rejected && !res.cached:
		return authFailureRefreshRejected
	case res.err != nil && !res.rejected:
		// A network error or a 5xx: Google didn't say anything about the credentials.
		return authFailureUnconfirmed
	case accountCheck:
		// A rejection shared from a refresh moments ago, which was already counted when it happened.
		return authFailureUnconfirmed
	default:
		// The request itself was rejected, even if the refresh worked.
		return authFailureRejected
	}
}

// handleListenAuthFailure handles Google rejecting the long polling request or its token refresh, or
// (accountCheck) a config without account email at connect. It refreshes the credentials and returns true if
// the long polling loop should retry (after waiting out the backoff, unless the check confirmed the account),
// or false if it should stop (after sending ListenFatalError if the session is gone). listenID is the loop's
// ID: once the loop was stopped (e.g. by Disconnect), it returns false without sending events.
func (c *Client) handleListenAuthFailure(ctx context.Context, listenID int64, loggedIn, background, accountCheck bool, cause error) bool {
	log := zerolog.Ctx(ctx)
	epoch := c.authFailures.currentEpoch()
	checked := c.AuthData.CookiesVersion()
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
	if accountCheck && res.ok() {
		log.Info().Msg("Config has the account email again, polling")
		return true
	}
	// A cookie rejection only counts toward the fast confirmation if the rejected request carried the cookies
	// the session still has: a rejection of cookies that a rotation replaced since says nothing about the
	// new ones.
	cookies := c.AuthData.CookiesVersion()
	sent, tagged := sentCookiesVersion(cause)
	kind := classifyAuthCheck(res, accountCheck, tagged && sent == cookies && c.isCookieRejection(cause))
	if tagged && sent != checked && kind == authFailureRejected {
		// The request carried cookies that were replaced before this check (e.g. a long poll that was
		// rejected late), and the recovery worked on the current ones: the rejection says nothing about them.
		// A rotation by this check's own recovery doesn't make the rejection late: otherwise a session whose
		// recovery rotates the cookies every time would never count a rejection.
		kind = authFailureUnconfirmed
	}
	c.authFailures.cookiesSeen(epoch, cookies)
	giveUp, backoff, stale := c.authFailures.recordCheck(epoch, time.Now(), kind, res.conclusive && !res.cached)
	if stale {
		log.Debug().Msg("Session was reset while refreshing credentials")
		return false
	}
	failures, rejections, firstFailure := c.authFailures.snapshot()
	if giveUp && c.AuthData.CookiesVersion() != cookies {
		// The cookies changed while this check ran: the verdict was about the old ones, so retry with the new.
		// The session-wide deadline has passed all the same, so the next check with stable cookies gives up.
		log.Info().Msg("Cookies changed during the credential check, not giving up yet")
		giveUp = false
	}
	if giveUp {
		log.Error().
			Err(cause).
			Int("failures", failures).
			Int("refresh_rejections", rejections).
			Time("first_failure", firstFailure).
			Msg("Google kept rejecting the credentials, giving up")
		if loggedIn {
			err := fmt.Errorf("%w: %w", ErrAuthRecoveryExhausted, cause)
			if c.AuthData.IsGoogleAccount() {
				err = fmt.Errorf("%w: %w", err, &CookiesRejectedError{Version: cookies})
			}
			c.triggerEvent(&events.ListenFatalError{Error: err})
		}
		return false
	}
	log.Warn().
		Err(cause).
		AnErr("refresh_error", res.err).
		Int("failures", failures).
		Int("refresh_rejections", rejections).
		Bool("counted", kind != authFailureUnconfirmed).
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
