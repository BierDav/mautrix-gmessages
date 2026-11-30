package libgm

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exhttp"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/crypto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/events"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/util"
)

type AuthData struct {
	// Keys used to encrypt communication with the phone
	RequestCrypto *crypto.AESCTRHelper `json:"request_crypto,omitempty"`
	// Key used to sign requests to refresh the tachyon auth token from the server
	RefreshKey *crypto.JWK `json:"refresh_key,omitempty"`
	// Identity of the paired phone and browser
	Browser *gmproto.Device `json:"browser,omitempty"`
	Mobile  *gmproto.Device `json:"mobile,omitempty"`
	// Key used to authenticate with the server
	TachyonAuthToken []byte    `json:"tachyon_token,omitempty"`
	TachyonExpiry    time.Time `json:"tachyon_expiry,omitzero"`
	TachyonTTL       int64     `json:"tachyon_ttl,omitempty"`
	// Unknown encryption key, not used for anything
	WebEncryptionKey []byte `json:"web_encryption_key,omitempty"`

	SessionID   uuid.UUID `json:"session_id,omitempty"`
	DestRegID   uuid.UUID `json:"dest_reg_id,omitempty"`
	DestPhoneID uint64    `json:"dest_phone_id,omitempty"`
	PairingID   uuid.UUID `json:"pairing_id,omitempty"`

	Cookies map[string]string `json:"cookies,omitempty"`
	// cookieVersion changes whenever a session cookie (see sessionCookies) changes, so the auth recovery can
	// tell whether a rejection was about the cookies the session holds now.
	cookieVersion uint64

	// lock guards every field above once the auth data is in use by a client. Code that changes a field
	// while a client may be running (token refreshes, cookie updates, clearing the pairing) holds it for
	// writing, and serializing (MarshalJSON, which is how the bridge saves the login) holds it for reading,
	// so a save never sees a half-updated session.
	lock sync.RWMutex
}

type marshalableAuthData AuthData

func (ad *AuthData) MarshalJSON() ([]byte, error) {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return json.Marshal((*marshalableAuthData)(ad))
}

func (ad *AuthData) SetCookies(cookies map[string]string) {
	ad.lock.Lock()
	ad.Cookies = cookies
	ad.cookieVersion++
	ad.lock.Unlock()
}

// sessionCookies are the cookies that identify or authenticate the Google account session. Others, such as
// SIDCC and __Secure-1PSIDCC, which Google updates on nearly every response, don't change which session a
// request belongs to, so changing them doesn't change CookiesVersion.
var sessionCookies = map[string]bool{
	"SID": true, "HSID": true, "SSID": true, "APISID": true, "SAPISID": true,
	"__Secure-1PSID": true, "__Secure-3PSID": true,
	"__Secure-1PAPISID": true, "__Secure-3PAPISID": true,
	"__Secure-1PSIDTS": true, "__Secure-3PSIDTS": true,
	"OSID": true, "__Secure-OSID": true,
}

// CookiesVersion returns a value that changes whenever the cookies are replaced or a session cookie (one that
// identifies or authenticates the session, such as SID or __Secure-1PSIDTS) changes.
func (ad *AuthData) CookiesVersion() uint64 {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.cookieVersion
}

// tachyonTokenUsable reports whether the tachyon token hasn't expired yet, even if it's due for a refresh.
func (ad *AuthData) tachyonTokenUsable(now time.Time) bool {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.TachyonAuthToken != nil && ad.TachyonExpiry.After(now)
}

func (ad *AuthData) CopyForRepair() *AuthData {
	newAD := NewAuthData()
	ad.lock.RLock()
	newAD.Cookies = maps.Clone(ad.Cookies)
	newAD.DestPhoneID = ad.DestPhoneID
	ad.lock.RUnlock()
	return newAD
}

// CopyForReauth stages replacement cookies while keeping the existing pairing and its keys.
// The fields shared with the old session are immutable once paired.
func (ad *AuthData) CopyForReauth(cookies map[string]string) *AuthData {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	if ad.TachyonAuthToken == nil || ad.PairingID == uuid.Nil || ad.Mobile == nil || ad.Browser == nil {
		return nil
	}
	return &AuthData{
		RequestCrypto:    ad.RequestCrypto,
		RefreshKey:       ad.RefreshKey,
		Browser:          ad.Browser,
		Mobile:           ad.Mobile,
		TachyonAuthToken: ad.TachyonAuthToken,
		TachyonExpiry:    ad.TachyonExpiry,
		TachyonTTL:       ad.TachyonTTL,
		WebEncryptionKey: ad.WebEncryptionKey,
		SessionID:        ad.SessionID,
		DestRegID:        ad.DestRegID,
		DestPhoneID:      ad.DestPhoneID,
		PairingID:        ad.PairingID,
		Cookies:          maps.Clone(cookies),
	}
}

func (ad *AuthData) ClearPairing() {
	ad.lock.Lock()
	defer ad.lock.Unlock()
	ad.Browser = nil
	ad.Mobile = nil
	ad.TachyonAuthToken = nil
	ad.TachyonExpiry = time.Time{}
	ad.TachyonTTL = 0
	ad.WebEncryptionKey = nil
	ad.PairingID = uuid.Nil
}

// HasPairing reports whether the auth data holds a complete pairing (a tachyon token, a pairing ID and the
// paired phone), which a login with new cookies can reuse.
func (ad *AuthData) HasPairing() bool {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.TachyonAuthToken != nil && ad.PairingID != uuid.Nil && ad.Mobile != nil && ad.Browser != nil
}

// tachyonToken returns the current tachyon auth token.
func (ad *AuthData) tachyonToken() []byte {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.TachyonAuthToken
}

// devices returns the paired browser and phone.
func (ad *AuthData) devices() (browser, mobile *gmproto.Device) {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.Browser, ad.Mobile
}

func (ad *AuthData) browserDevice() *gmproto.Device {
	browser, _ := ad.devices()
	return browser
}

func (ad *AuthData) mobileDevice() *gmproto.Device {
	_, mobile := ad.devices()
	return mobile
}

// tachyonState returns what a token refresh needs, read at once.
func (ad *AuthData) tachyonState() (browser *gmproto.Device, token []byte, expiry time.Time) {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.Browser, ad.TachyonAuthToken, ad.TachyonExpiry
}

func (ad *AuthData) AddCookiesToRequest(req *http.Request) {
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	ad.addCookiesToRequestLocked(req)
}

type sentCookiesKey struct{}

// addCookiesToRequest adds the cookies like AddCookiesToRequest and returns req tagged with the version of
// the cookies it carries, which sentCookiesVersion reads back from the error of its response.
func (ad *AuthData) addCookiesToRequest(req *http.Request) *http.Request {
	ad.lock.RLock()
	version := ad.cookieVersion
	ad.addCookiesToRequestLocked(req)
	ad.lock.RUnlock()
	return req.WithContext(context.WithValue(req.Context(), sentCookiesKey{}, version))
}

// sentCookiesVersion returns the version of the cookies sent with the request that err is the response of.
func sentCookiesVersion(err error) (uint64, bool) {
	var httpErr events.HTTPError
	if !errors.As(err, &httpErr) || httpErr.Resp == nil || httpErr.Resp.Request == nil {
		return 0, false
	}
	version, ok := httpErr.Resp.Request.Context().Value(sentCookiesKey{}).(uint64)
	return version, ok
}

func (ad *AuthData) addCookiesToRequestLocked(req *http.Request) {
	if ad.Cookies == nil {
		return
	}
	for name, value := range ad.Cookies {
		req.AddCookie(&http.Cookie{Name: name, Value: value})
	}
	sapisid, ok := ad.Cookies["SAPISID"]
	if ok {
		req.Header.Set("Authorization", SAPISIDHash(util.MessagesBaseURL, sapisid))
	}
}

// UpdateCookiesFromResponse merges the cookies the response sets into the auth data and returns the names
// of the cookies whose value changed. Cookies being deleted or set to an empty value are ignored, so that
// a response can't take away a cookie the session needs.
func (ad *AuthData) UpdateCookiesFromResponse(resp *http.Response) (changed []string) {
	ad.lock.Lock()
	defer ad.lock.Unlock()
	return ad.updateCookiesFromResponseLocked(resp)
}

func (ad *AuthData) updateCookiesFromResponseLocked(resp *http.Response) (changed []string) {
	if ad.Cookies == nil {
		return nil
	}
	now := time.Now()
	for _, cookie := range resp.Cookies() {
		if cookie.Value == "" || cookie.MaxAge < 0 || (!cookie.Expires.IsZero() && cookie.Expires.Before(now)) {
			continue
		}
		if ad.Cookies[cookie.Name] != cookie.Value {
			ad.Cookies[cookie.Name] = cookie.Value
			changed = append(changed, cookie.Name)
		}
	}
	if slices.ContainsFunc(changed, func(name string) bool { return sessionCookies[name] }) {
		ad.cookieVersion++
	}
	return changed
}

func (ad *AuthData) HasCookies() bool {
	if ad == nil {
		return false
	}
	ad.lock.RLock()
	defer ad.lock.RUnlock()
	return ad.Cookies != nil
}

func (ad *AuthData) IsGoogleAccount() bool {
	return ad.DestRegID != uuid.Nil
}

func (ad *AuthData) AuthNetwork() string {
	if ad.IsGoogleAccount() {
		return util.GoogleNetwork
	}
	return ""
}

const RefreshTachyonBuffer = 1 * time.Hour

type Proxy func(*http.Request) (*url.URL, error)
type EventHandler func(evt any)

type updateDedupItem struct {
	id   string
	hash [32]byte
}

const DefaultBugleDefaultCheckInterval = 2*time.Hour + 55*time.Minute
const minBugleDefaultCheckInterval = 1 * time.Hour

type Client struct {
	Logger         zerolog.Logger
	evHandler      EventHandler
	sessionHandler *SessionHandler

	longPollingConn atomic.Pointer[io.ReadCloser]
	listenID        atomic.Int64
	skipCount       int
	hmacFailures    atomic.Int32
	disconnecting   atomic.Bool

	pingInterval             time.Duration
	alertTimeoutCount        int
	pingShortCircuit         chan struct{}
	phone                    phoneLiveness
	dataReceiveCheckInterval time.Duration
	nextDataReceiveCheck     time.Time
	nextDataReceiveCheckLock sync.Mutex
	lastBugleDefaultCheck    time.Time
	bugleDefaultCheckLock    sync.Mutex

	recentUpdates    [8]updateDedupItem
	recentUpdatesPtr int

	conversationsFetchedOnce bool

	// authFailures is the auth recovery state of the current session. It's reset on every connect and
	// disconnect, so a session that gave up doesn't take its spent budget into a new login.
	authFailures authFailureTracker
	// authRefreshSem serializes credential refreshes after a rejection. It's a channel rather than a mutex
	// so that waiting for it respects the caller's context. It guards lastAuthRefresh*.
	authRefreshSem        chan struct{}
	lastAuthRefresh       time.Time
	lastAuthRefreshResult authRefreshResult
	// lastAuthRefreshEpoch is the authFailures epoch of lastAuthRefreshResult, which is only shared within it.
	lastAuthRefreshEpoch uint64

	// sessionGen changes when the client is disconnected. Credentials that a request brings back (a refreshed
	// token, new cookies) are only stored, and the events about them only sent, if the generation is still
	// the one the request started in, so a request that was in flight when the session was logged out or
	// invalidated can't bring the old credentials back. It's changed with AuthData.lock held.
	sessionGen atomic.Uint64

	// connLock serializes starting and stopping long polling (Connect, Reconnect, Disconnect), so that a loop
	// is never started for a session that a concurrent Disconnect ended. It guards conn*.
	connLock sync.Mutex
	// connBase is the context of the current connection: set by Connect and cleared by Disconnect. Reconnect
	// only works while it's set, so a client that was disconnected (or replaced) can't start polling again.
	connBase context.Context
	// connCancel cancels the context of the current long polling loop and the work that belongs to it
	// (pinger, post-connect requests). Reconnect and Disconnect call it.
	connCancel context.CancelFunc

	GaiaHackyDeviceSwitcher int

	PairCallback atomic.Pointer[func(data *gmproto.PairedData)]

	AuthData *AuthData
	PushKeys *PushKeys
	Config   *gmproto.Config

	http   *http.Client
	lphttp *http.Client
}

func NewAuthData() *AuthData {
	return &AuthData{
		RequestCrypto: crypto.NewAESCTRHelper(),
		RefreshKey:    crypto.GenerateECDSAKey(),
	}
}

func NewClient(authData *AuthData, pk *PushKeys, logger zerolog.Logger, httpSettings exhttp.ClientSettings) *Client {
	sessionHandler := &SessionHandler{
		responseWaiters: make(map[string]chan<- *IncomingRPCMessage),
	}
	cli := &Client{
		AuthData:       authData,
		PushKeys:       pk,
		Logger:         logger,
		sessionHandler: sessionHandler,

		http:   httpSettings.Compile(),
		lphttp: httpSettings.WithGlobalTimeout(30 * time.Minute).Compile(),

		pingShortCircuit:         make(chan struct{}),
		authRefreshSem:           make(chan struct{}, 1),
		pingInterval:             1 * time.Minute,
		alertTimeoutCount:        4,
		dataReceiveCheckInterval: DefaultBugleDefaultCheckInterval,
	}
	sessionHandler.client = cli
	return cli
}

func (c *Client) CurrentSessionID() string {
	if c == nil {
		return ""
	}
	return c.sessionHandler.sessionID
}

var ErrClientIsNil = errors.New("client is nil")

// ErrClientDisconnected is returned by a credential refresh that finished after the client was disconnected.
// Its result was discarded.
var ErrClientDisconnected = errors.New("client was disconnected")

func (c *Client) getSessionHandler() *SessionHandler {
	if c == nil {
		return nil
	}
	return c.sessionHandler
}

// SetEventHandler sets the global event handler for all received data.
// The method is called synchronously and must not make any outgoing requests or otherwise block for too long.
func (c *Client) SetEventHandler(eventHandler EventHandler) {
	if c != nil {
		c.evHandler = eventHandler
	}
}

func (c *Client) SetPingInterval(interval time.Duration) {
	if c != nil && interval >= 1*time.Minute && interval < 4*time.Hour {
		c.pingInterval = interval
	}
}

func (c *Client) SetAlertTimeoutCount(count int) {
	if c != nil && count > 0 {
		c.alertTimeoutCount = count
	}
}

// SetDataReceiveCheckInterval sets how often to send an extra GET_UPDATES call
// (and emit a NoDataReceived event) when no data has been received recently.
// Intervals shorter than 5 minutes are ignored to avoid draining the phone's battery.
func (c *Client) SetDataReceiveCheckInterval(interval time.Duration) {
	if interval >= 5*time.Minute {
		c.dataReceiveCheckInterval = interval
	}
}

func (c *Client) checkLoggedIn() error {
	if c == nil {
		return ErrClientIsNil
	}
	browser, token, _ := c.AuthData.tachyonState()
	if token == nil {
		return fmt.Errorf("no auth token")
	} else if browser == nil {
		return fmt.Errorf("not logged in")
	}
	return nil
}

// startLongPolling starts a long polling loop for session generation gen, with connLock held. base is the
// context of the connection: the loop runs in a context derived from it that's cancelled when the loop is
// replaced (Reconnect) or the client is disconnected. It fails if the client was disconnected after gen.
func (c *Client) startLongPolling(base context.Context, gen uint64) error {
	if c.sessionGen.Load() != gen {
		return ErrClientDisconnected
	}
	if c.connCancel != nil {
		c.connCancel()
	}
	ctx, cancel := context.WithCancel(base)
	c.connBase, c.connCancel = base, cancel
	c.bumpNextDataReceiveCheck(10 * time.Minute)

	//webEncryptionKeyResponse, err := c.GetWebEncryptionKey()
	//if err != nil {
	//	return fmt.Errorf("failed to get web encryption key: %w", err)
	//}
	//c.updateWebEncryptionKey(webEncryptionKeyResponse.GetKey())
	go c.doLongPoll(ctx, c.newListenerLocked(), true, false, c.postConnect)
	c.sessionHandler.startAckInterval()
	return nil
}

// connect starts the long polling of a new connection, unless the client was disconnected after gen.
func (c *Client) connect(ctx context.Context, gen uint64) error {
	c.connLock.Lock()
	defer c.connLock.Unlock()
	return c.startLongPolling(ctx, gen)
}

func (c *Client) Connect(ctx context.Context) error {
	if err := c.checkLoggedIn(); err != nil {
		return err
	}
	gen := c.sessionGen.Load()
	c.authFailures.resetSession(false)

	// Refresh the auth token here rather than leaving it to the long polling loop, so that
	// callers connecting for the first time (i.e. right after logging in) find out about
	// bad credentials synchronously.
	err := c.refreshAuthToken(nil)
	if err != nil {
		if isFatalRefreshError(err) {
			return fmt.Errorf("failed to refresh auth token: %w", err)
		}
		c.Logger.Warn().Err(err).Msg("Transient error refreshing auth token on connect, will retry in long polling loop")
	}
	return c.connect(ctx, gen)
}

// ConnectWithAuthRecovery connects an existing session like Connect, but a token refresh that Google rejects
// doesn't fail the call: the long polling loop retries it with the same bounded recovery it uses for rejected
// polling requests, and sends ListenFatalError only if Google keeps rejecting the credentials. Use Connect
// right after logging in, where bad credentials should fail synchronously.
//
// If the config fetched before (FetchConfig) has no account email for a Google account session, which is what
// signed-out cookies look like, the long polling loop first confirms the session with the same bounded
// recovery, and sends a ListenFatalError wrapping ErrAuthRecoveryExhausted and ErrNoEmailInConfig if the
// email doesn't come back.
func (c *Client) ConnectWithAuthRecovery(ctx context.Context) error {
	if err := c.checkLoggedIn(); err != nil {
		return err
	}
	gen := c.sessionGen.Load()
	noEmail := c.AuthData.IsGoogleAccount() && c.Config != nil && c.Config.GetDeviceInfo().GetEmail() == ""
	c.authFailures.resetSession(noEmail)
	err := c.refreshAuthTokenOpts(ctx, nil, false)
	if errors.Is(err, events.ErrRequestedEntityNotFound) {
		return fmt.Errorf("failed to refresh auth token: %w", err)
	} else if err != nil {
		c.Logger.Warn().Err(err).Msg("Error refreshing auth token on connect, will retry in long polling loop")
	}
	return c.connect(ctx, gen)
}

func (c *Client) ConnectBackground(ctx context.Context) error {
	if err := c.checkLoggedIn(); err != nil {
		return err
	}
	cleanExit := c.doLongPoll(ctx, c.newListener(), true, true, nil)
	c.sessionHandler.sendAckRequest()
	if !cleanExit {
		return fmt.Errorf("polling exited uncleanly")
	}
	return nil
}

// postConnectDelay is how long postConnect waits after the long polling connected. It's a variable so that
// tests can shorten it.
var postConnectDelay = 2 * time.Second

// postConnect makes the session active after the long polling connected. ctx is the long polling loop's
// context, bound to its session generation: postConnect stops once it's cancelled (the loop was replaced or
// the client disconnected) or the client was disconnected after that generation, so it never sends requests
// for a later session or a replaced loop.
func (c *Client) postConnect(ctx context.Context) {
	stopped := func() bool {
		if _, err := c.requestGen(ctx); err != nil || ctx.Err() != nil {
			c.Logger.Debug().Msg("Client was disconnected, stopping post-connect")
			return true
		}
		return false
	}
	wait := func(d time.Duration) bool {
		select {
		case <-time.After(d):
			return !stopped()
		case <-ctx.Done():
			return !stopped()
		}
	}
	if !wait(postConnectDelay) {
		return
	}
	if c.skipCount > 0 {
		c.Logger.Warn().Int("skip_count", c.skipCount).Msg("Skip count is non-zero in postConnect, waiting longer")
		for i := 0; i < 3 && c.skipCount > 0; i++ {
			if !wait(1 * time.Second) {
				return
			}
		}
		if c.skipCount > 0 {
			c.Logger.Warn().Int("skip_count", c.skipCount).Msg("Skip count is still non-zero")
		}
		c.triggerEvent(&events.HackySetActiveMayFail{})
	}
	if stopped() {
		return
	}
	c.Logger.Debug().Msg("Sending acks before get updates request")
	c.sessionHandler.sendAckRequest()
	if !wait(1 * time.Second) {
		return
	}
	c.Logger.Debug().Msg("Sending get updates request")
	err := c.SetActiveSession(ctx)
	if err != nil {
		c.Logger.Err(err).Msg("Failed to set active session")
		c.triggerEvent(&events.PingFailed{
			Error: fmt.Errorf("failed to set active session: %w", err),
		})
		return
	}
	c.Logger.Debug().Msg("Sent set active session/get updates request")

	if !c.shouldCheckBugleDefault() {
		c.Logger.Debug().Msg("Skipping bugle default check, already checked recently")
		return
	}
	doneChan := make(chan struct{})
	go func() {
		select {
		case <-time.After(5 * time.Second):
			c.Logger.Warn().Msg("Checking bugle default on connect is taking long")
			select {
			case c.pingShortCircuit <- struct{}{}:
			default:
			}
		case <-doneChan:
		}
	}()
	bugleRes, err := c.IsBugleDefault(ctx)
	close(doneChan)
	if err != nil {
		c.Logger.Err(err).Msg("Failed to check bugle default")
		return
	}
	c.Logger.Debug().Bool("bugle_default", bugleRes.Success).Msg("Got is bugle default response on connect")
}

func (c *Client) shouldCheckBugleDefault() bool {
	c.bugleDefaultCheckLock.Lock()
	defer c.bugleDefaultCheckLock.Unlock()
	if time.Since(c.lastBugleDefaultCheck) < minBugleDefaultCheckInterval {
		return false
	}
	c.lastBugleDefaultCheck = time.Now()
	return true
}

func (c *Client) Disconnect() {
	if c == nil {
		return
	}
	// Under connLock, so that a Reconnect (e.g. of the ping recovery) can't start polling again after this.
	c.connLock.Lock()
	c.endSessionGen()
	if c.connCancel != nil {
		c.connCancel()
	}
	c.connBase, c.connCancel = nil, nil
	c.closeLongPolling()
	c.connLock.Unlock()
	c.authFailures.resetSession(false)
	c.sessionHandler.stopAckInterval()
	// Fail any requests that are still waiting for a response from the phone:
	// the responses are delivered over the long polling connection, so they can
	// never arrive after it has been torn down.
	c.sessionHandler.cancelAllResponseWaiters()
	c.http.CloseIdleConnections()
}

func (c *Client) IsConnected() bool {
	// TODO add better check (longPollingConn is set to nil while the polling reconnects)
	return c != nil && c.longPollingConn.Load() != nil
}

func (c *Client) IsLoggedIn() bool {
	if c == nil || c.AuthData == nil {
		return false
	}
	browser, _ := c.AuthData.devices()
	return browser != nil && (!c.AuthData.IsGoogleAccount() || c.AuthData.HasCookies())
}

// Reconnect replaces the long polling connection of a connected client. If ctx is bound to a session
// generation (like the contexts of the long polling loop), it only reconnects while the client is still in
// that generation. It fails with ErrClientDisconnected if the client isn't connected (it was never connected,
// or was disconnected since), so a late caller can't start polling for a client that was disconnected or
// replaced.
func (c *Client) Reconnect(ctx context.Context) error {
	c.connLock.Lock()
	gen, err := c.requestGen(ctx)
	if err == nil && c.connBase == nil {
		err = ErrClientDisconnected
	}
	if err != nil {
		c.connLock.Unlock()
		c.Logger.Debug().Err(err).Msg("Not reconnecting, the client was disconnected")
		return err
	}
	c.closeLongPolling()
	if err = c.checkLoggedIn(); err == nil {
		err = c.startLongPolling(c.connBase, gen)
	} else if c.connCancel != nil {
		c.connCancel()
		c.connCancel = nil
	}
	c.connLock.Unlock()
	if err != nil {
		c.Logger.Err(err).Msg("Failed to reconnect")
		c.triggerEvent(&events.ListenFatalError{Error: fmt.Errorf("failed to reconnect: %w", err)})
		return err
	}
	c.Logger.Debug().Msg("Successfully reconnected to server")
	return nil
}

// connectAfterPairing replaces the long polling of a pairing that just finished (gen is its session
// generation) with the connection of the logged-in session, unless the client was disconnected since.
func (c *Client) connectAfterPairing(gen uint64) error {
	if err := c.checkLoggedIn(); err != nil {
		return err
	}
	c.connLock.Lock()
	defer c.connLock.Unlock()
	if c.sessionGen.Load() != gen {
		return ErrClientDisconnected
	}
	c.closeLongPolling()
	return c.startLongPolling(c.Logger.WithContext(context.TODO()), gen)
}

// endSessionGen starts a new session generation, so that requests started before it can no longer change
// the credentials.
func (c *Client) endSessionGen() {
	if c.AuthData == nil {
		c.sessionGen.Add(1)
		return
	}
	c.AuthData.lock.Lock()
	c.sessionGen.Add(1)
	c.AuthData.lock.Unlock()
}

type sessionGenContextKey struct{}

// withSessionGen binds the requests made with ctx to session generation gen: they aren't sent, and the
// credentials they bring back aren't stored, once the client was disconnected after gen.
func withSessionGen(ctx context.Context, gen uint64) context.Context {
	return context.WithValue(ctx, sessionGenContextKey{}, gen)
}

// bindSessionGen binds ctx to the current session generation, unless it's bound already.
func (c *Client) bindSessionGen(ctx context.Context) context.Context {
	if _, ok := ctx.Value(sessionGenContextKey{}).(uint64); ok {
		return ctx
	}
	return withSessionGen(ctx, c.sessionGen.Load())
}

// requestGen returns the session generation a request made with ctx belongs to: the one bound to ctx by
// withSessionGen, or the current one. It fails if the bound generation has ended.
func (c *Client) requestGen(ctx context.Context) (uint64, error) {
	current := c.sessionGen.Load()
	if gen, ok := ctx.Value(sessionGenContextKey{}).(uint64); ok && gen != current {
		return gen, ErrClientDisconnected
	}
	return current, nil
}

// mutateAuthData calls fn with the auth data locked for writing, unless the client was disconnected after
// gen was read. It returns whether fn was called.
func (c *Client) mutateAuthData(gen uint64, fn func(ad *AuthData)) bool {
	c.AuthData.lock.Lock()
	defer c.AuthData.lock.Unlock()
	if c.sessionGen.Load() != gen {
		return false
	}
	fn(c.AuthData)
	return true
}

func (c *Client) triggerEvent(evt any) {
	if c.evHandler != nil {
		c.evHandler(evt)
	}
}

func (c *Client) FetchConfig(ctx context.Context) error {
	gen := c.sessionGen.Load()
	config, err := c.fetchConfig(ctx)
	if err != nil {
		return fmt.Errorf("failed to fetch config: %w", err)
	}
	if deviceID := config.GetDeviceInfo().GetDeviceID(); deviceID != "" && c.AuthData != nil {
		sessionID, err := uuid.Parse(deviceID)
		if err != nil {
			c.Logger.Err(err).Str("device_id", deviceID).Msg("Failed to parse device ID")
		} else {
			c.mutateAuthData(gen, func(ad *AuthData) { ad.SessionID = sessionID })
		}
	}
	c.Config = config
	return nil
}

func (c *Client) fetchConfig(ctx context.Context) (*gmproto.Config, error) {
	if c == nil {
		return nil, ErrClientIsNil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, util.ConfigURL, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to prepare request: %w", err)
	}
	util.BuildRelayHeaders(req, "", "*/*")
	req.Header.Set("sec-fetch-site", "same-origin")
	req.Header.Del("x-user-agent")
	req.Header.Del("origin")
	gen, err := c.requestGen(ctx)
	if err != nil {
		return nil, err
	}
	req = c.AuthData.addCookiesToRequest(req)

	resp, err := c.http.Do(req)
	if resp != nil {
		c.updateCookiesFromResponse(gen, resp)
	}
	config, err := typedHTTPResponse[*gmproto.Config](resp, err)
	if err != nil {
		return nil, err
	}

	version, parseErr := config.ParsedClientVersion()
	if parseErr != nil {
		return nil, fmt.Errorf("failed to parse client version: %w", err)
	}

	currVersion := util.ConfigMessage
	if version.Year != currVersion.Year || version.Month != currVersion.Month || version.Day != currVersion.Day {
		toLog := c.diffVersionFormat(currVersion, version)
		c.Logger.Trace().Any("version", toLog).Msg("Messages for web version is not latest")
	} else {
		c.Logger.Debug().Any("version", currVersion).Msg("Using latest messages for web version")
	}

	return config, nil
}

func (c *Client) diffVersionFormat(curr *gmproto.ConfigVersion, latest *gmproto.ConfigVersion) string {
	return fmt.Sprintf("%d.%d.%d -> %d.%d.%d", curr.Year, curr.Month, curr.Day, latest.Year, latest.Month, latest.Day)
}

// updateTachyonAuthToken stores a new tachyon token unless the client was disconnected after gen was read.
// It returns whether the token was stored.
func (c *Client) updateTachyonAuthToken(gen uint64, data *gmproto.TokenData) bool {
	validForDuration := time.Duration(data.GetTTL()) * time.Microsecond
	if validForDuration == 0 {
		validForDuration = 24 * time.Hour
	}
	expiry := time.Now().UTC().Add(validForDuration)
	if !c.mutateAuthData(gen, func(ad *AuthData) {
		ad.TachyonAuthToken = data.GetTachyonAuthToken()
		ad.TachyonExpiry = expiry
		ad.TachyonTTL = validForDuration.Microseconds()
	}) {
		c.Logger.Debug().Msg("Client was disconnected while refreshing the tachyon token, discarding the new token")
		return false
	}
	c.Logger.Debug().
		Time("tachyon_expiry", expiry).
		Int64("valid_for", data.GetTTL()).
		Msg("Updated tachyon token")
	return true
}

type PushKeys struct {
	URL    string
	P256DH []byte
	Auth   []byte
}

func (c *Client) RegisterPush(ctx context.Context, keys *PushKeys) error {
	if c.PushKeys == nil || c.PushKeys.URL != keys.URL {
		err := c.refreshAuthToken(keys)
		if err != nil {
			return fmt.Errorf("failed to refresh auth token: %w", err)
		}
	}
	err := c.UpdateSettings(ctx, &gmproto.SettingsUpdateRequest{
		PushSettings: &gmproto.SettingsUpdateRequest_PushSettings{
			Enabled: true,
		},
	})
	if err != nil {
		return fmt.Errorf("failed to update settings to enable push: %w", err)
	}
	c.PushKeys = keys
	return nil
}

func isFatalRefreshError(err error) bool {
	if errors.Is(err, events.ErrInvalidCredentials) || errors.Is(err, events.ErrRequestedEntityNotFound) {
		return true
	}
	var httpErr events.HTTPError
	if errors.As(err, &httpErr) {
		switch httpErr.Resp.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
			return true
		}
	}
	return false
}

func (c *Client) refreshAuthToken(pushKeyOverride *PushKeys) error {
	return c.refreshAuthTokenOpts(c.Logger.WithContext(context.TODO()), pushKeyOverride, false)
}

// RefreshAuthToken forces a token refresh to verify replacement Google account cookies.
func (c *Client) RefreshAuthToken(ctx context.Context) error {
	return c.refreshAuthTokenOpts(ctx, nil, true)
}

// refreshAuthTokenOpts refreshes the tachyon token if it expires soon, if push keys are given, or if force is set.
func (c *Client) refreshAuthTokenOpts(ctx context.Context, pushKeyOverride *PushKeys, force bool) error {
	gen, err := c.requestGen(ctx)
	if err != nil {
		return err
	}
	browser, token, expiry := c.AuthData.tachyonState()
	if browser == nil || (time.Until(expiry) > RefreshTachyonBuffer && pushKeyOverride == nil && !force) {
		return nil
	}
	jwk := c.AuthData.RefreshKey
	requestID := uuid.NewString()
	timestamp := time.Now().UnixMilli() * 1000

	signBytes := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", requestID, timestamp)))
	privKey, err := jwk.GetPrivateKey()
	if err != nil {
		return err
	}
	sig, err := ecdsa.SignASN1(rand.Reader, privKey, signBytes[:])
	if err != nil {
		return err
	}

	var moreParams *gmproto.RegisterRefreshRequest_MoreParameters
	keys := c.PushKeys
	if pushKeyOverride != nil {
		keys = pushKeyOverride
	}
	if keys != nil {
		moreParams = &gmproto.RegisterRefreshRequest_MoreParameters{
			Three: 3,
		}
		moreParams.PushReg = &gmproto.RegisterRefreshRequest_PushRegistration{
			Type:   "messages_web",
			Url:    keys.URL,
			P256Dh: base64.RawURLEncoding.EncodeToString(keys.P256DH),
			Auth:   base64.RawURLEncoding.EncodeToString(keys.Auth),
		}
	}
	c.Logger.Debug().
		Time("tachyon_expiry", expiry).
		Bool("force_refresh", pushKeyOverride != nil || force).
		Bool("include_push_keys", moreParams.GetPushReg() != nil).
		Msg("Refreshing auth token")

	payload := &gmproto.RegisterRefreshRequest{
		MessageAuth: &gmproto.AuthMessage{
			RequestID:        requestID,
			TachyonAuthToken: token,
			Network:          c.AuthData.AuthNetwork(),
			ConfigVersion:    util.ConfigMessage,
		},
		CurrBrowserDevice: browser,
		UnixTimestamp:     timestamp,
		Signature:         sig,
		Parameters: &gmproto.RegisterRefreshRequest_Parameters{
			EmptyArr:       &gmproto.EmptyArr{},
			MoreParameters: moreParams,
		},
		MessageType: 2, // hmm
	}

	resp, err := typedHTTPResponse[*gmproto.RegisterRefreshResponse](
		c.makeProtobufHTTPRequestContext(ctx, util.RegisterRefreshURL, payload, ContentTypePBLite, false),
	)
	if err != nil {
		return err
	}

	if resp.GetTokenData().GetTachyonAuthToken() == nil {
		return fmt.Errorf("no tachyon auth token in refresh response")
	}

	if !c.updateTachyonAuthToken(gen, resp.GetTokenData()) {
		return ErrClientDisconnected
	}
	c.triggerEvent(&events.AuthTokenRefreshed{})
	return nil
}
