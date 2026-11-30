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
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/exsync"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/connector/gmdb"
	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

type conversationMeta struct {
	markedSpamAt          time.Time
	cancelPendingBackfill atomic.Pointer[context.CancelFunc]
	resyncGen             atomic.Uint64
	newestConvTS          int64
	unread                bool
	readUpTo              string
	readUpToTS            time.Time

	queuedMessages    []string
	queuedMessageNext int
	queuedMessageGen  uint64
}

type messageQueueWorker struct {
	context.Context
	cancel context.CancelFunc
}

type sessionScope struct {
	ctx    context.Context
	cancel context.CancelFunc
}

type GMClient struct {
	Main      *GMConnector
	UserLogin *bridgev2.UserLogin
	Client    *libgm.Client
	Meta      *UserLoginMetadata

	fullMediaRequests *exsync.Set[fullMediaRequestKey]

	longPollingError       error
	browserInactiveType    status.BridgeStateErrorCode
	SwitchedToGoogleLogin  bool
	batteryLow             bool
	mobileData             bool
	PhoneResponding        bool
	ready                  bool
	sessionID              string
	batteryLowAlertSent    time.Time
	didHackySetActive      bool
	noDataReceivedRecently bool
	lastDataReceived       time.Time
	syncingConversations   atomic.Bool
	syncingMobileDatabase  atomic.Bool
	pushThrottled          atomic.Bool
	phoneHasNoSIM          atomic.Bool
	stallRecoveryRunning   atomic.Bool
	phoneCheckRunning      atomic.Bool
	simRefreshedOnce       atomic.Bool
	lastConversationList   atomic.Int64
	pushStreamGen          atomic.Uint64
	pushStreamStart        atomic.Int64
	avatarFetchTimedOutAt  atomic.Int64
	sessionSave            sessionSaver
	reactivate             reactivator
	// sessionLock serializes changes to the session: connecting, disconnecting, invalidating it and
	// replacing it with a re-login. It's taken before GMConnector.loginLock.
	sessionLock sync.Mutex
	eventLock   sync.RWMutex
	// replaced is set once a re-login replaced this client with successor. A replaced client neither
	// handles events nor saves the login.
	replaced  atomic.Bool
	successor *GMClient
	// stopped is set while bridgev2 has disconnected the client (to delete the login, stop the bridge or
	// recreate the client) and hasn't connected it again. A re-login doesn't swap in a session then.
	stopped bool
	// scope is cancelled when the client disconnects, which stops work started for that connection.
	scope atomic.Pointer[sessionScope]

	// portalSIMLock guards the SIM fields of portal metadata (see portalSIMState).
	portalSIMLock sync.Mutex
	// simRefreshLock guards the state of the room SIM refresh (see onSIMsChanged).
	simRefreshLock    sync.Mutex
	simRefreshPending bool
	simRefreshRunning bool
	simRefreshCtx     context.Context
	simRefreshCancel  context.CancelFunc
	// simRefreshFunc replaces refreshAllPortalSIMs in tests.
	simRefreshFunc func(ctx context.Context)

	simMismatchNoticed   *exsync.Set[string]
	chatInfoCache        *exsync.Map[string, *gmproto.Conversation]
	chatInfoFetchFailed  *exsync.Map[string, time.Time]
	conversationMeta     map[string]*conversationMeta
	conversationMetaLock sync.Mutex

	dmsByPhone map[string]*gmdb.DirectConversation
	dmsByConv  map[networkid.PortalID]*gmdb.DirectConversation
	dmsLock    sync.Mutex

	pendingSends     map[networkid.TransactionID]pendingSend
	pendingSendsLock sync.Mutex

	messageQueue       chan *libgm.WrappedMessage
	messageQueueWorker atomic.Pointer[messageQueueWorker]

	contactsFetchLock  sync.Mutex
	contactsLock       sync.RWMutex
	contactsFetchedAt  time.Time
	cachedContacts     []*gmproto.Contact
	contactsByNumber   map[string]*gmproto.Contact
	contactsRefreshing atomic.Bool
}

var _ bridgev2.NetworkAPI = &GMClient{}
var _ bridgev2.OutgoingTimeoutSuppressingNetworkAPI = &GMClient{}

func (gc *GMClient) SuppressOutgoingTimeouts() bool {
	return gc.pushThrottled.Load()
}

func (gc *GMConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	gcli, err := gc.newGMClient(ctx, login, login.Metadata.(*UserLoginMetadata))
	if err != nil {
		return err
	}
	gcli.NewClient()
	login.Client = gcli
	return nil
}

// newGMClient creates the client of login without its libgm client, which NewClient creates.
func (gc *GMConnector) newGMClient(ctx context.Context, login *bridgev2.UserLogin, meta *UserLoginMetadata) (*GMClient, error) {
	gcli := &GMClient{
		Main:      gc,
		UserLogin: login,
		Meta:      meta,

		longPollingError:    errors.New("not connected"),
		PhoneResponding:     true,
		fullMediaRequests:   exsync.NewSet[fullMediaRequestKey](),
		conversationMeta:    make(map[string]*conversationMeta),
		chatInfoCache:       exsync.NewMap[string, *gmproto.Conversation](),
		simMismatchNoticed:  exsync.NewSet[string](),
		chatInfoFetchFailed: exsync.NewMap[string, time.Time](),
		pendingSends:        make(map[networkid.TransactionID]pendingSend),
		dmsByPhone:          make(map[string]*gmdb.DirectConversation),
		dmsByConv:           make(map[networkid.PortalID]*gmdb.DirectConversation),

		messageQueue: make(chan *libgm.WrappedMessage, 128),
	}
	convs, err := gc.DB.DirectConversation.GetAll(ctx, login.ID)
	if err != nil {
		return nil, err
	}
	emptyIDPortal := gcli.MakePortalID("")
	for _, conv := range convs {
		if conv.PortalID == emptyIDPortal {
			err = gc.DB.DirectConversation.Delete(ctx, conv)
			if err != nil {
				return nil, err
			}
			continue
		}
		gcli.dmsByPhone[conv.PhoneNumber] = conv
		gcli.dmsByConv[conv.PortalID] = conv
	}
	return gcli, nil
}

// Connect is called by bridgev2. On a client that a re-login replaced, it connects the replacement, as
// bridgev2 may still hold the old client.
func (gc *GMClient) Connect(ctx context.Context) {
	gc.sessionLock.Lock()
	if next := gc.successor; next != nil {
		gc.sessionLock.Unlock()
		next.Connect(ctx)
		return
	}
	defer gc.sessionLock.Unlock()
	gc.stopped = false
	gc.connectLocked(ctx)
}

// reconnect connects the client again on the connector's own initiative. Unlike Connect, it does nothing
// once a re-login replaced the client or bridgev2 disconnected it.
func (gc *GMClient) reconnect(ctx context.Context) {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	if gc.replaced.Load() || gc.stopped {
		return
	}
	gc.connectLocked(ctx)
}

// sessionContext returns a context that's cancelled when the client disconnects, for work that belongs to
// the current connection.
func (gc *GMClient) sessionContext() context.Context {
	if scope := gc.scope.Load(); scope != nil {
		return scope.ctx
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func (gc *GMClient) connectLocked(ctx context.Context) {
	if gc.replaced.Load() {
		return
	}
	scopeCtx, cancel := context.WithCancel(gc.UserLogin.Log.WithContext(gc.Main.br.BackgroundCtx))
	if previous := gc.scope.Swap(&sessionScope{ctx: scopeCtx, cancel: cancel}); previous != nil {
		previous.cancel()
	}
	if hooks := gc.Main.testHooks; hooks != nil {
		hooks.connect(gc)
		return
	}
	gc.sessionSave.start()
	gc.resetPushStream()
	gc.startMessageQueue(ctx)
	if gc.Client == nil {
		gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      GMNotLoggedIn,
			UserAction: status.UserActionRelogin,
		})
		return
	} else if gc.Meta.Session.IsGoogleAccount() && !gc.Meta.Session.HasCookies() {
		gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      GMNotLoggedInCanReauth,
			UserAction: status.UserActionRelogin,
		})
		return
	} else if gc.Meta.Session.IsGoogleAccount() && gc.Meta.Session.HasCookies() && gc.Meta.Session.PairingID == uuid.Nil {
		gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      GMNotLoggedInCanRepair,
			UserAction: status.UserActionRelogin,
		})
		return
	} else if gc.Meta.Session.TachyonAuthToken == nil {
		gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      GMNotLoggedIn,
			UserAction: status.UserActionRelogin,
		})
		return
	}
	gc.deleteEmptyIDPortal(ctx)
	err := gc.Client.FetchConfig(ctx)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to fetch config")
		/*gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      GMConfigFetchFailed,
			Info: map[string]any{
				"go_error": err.Error(),
			},
		})
		return*/
	} else if gc.Meta.Session.IsGoogleAccount() && gc.Client.Config.GetDeviceInfo().GetEmail() == "" {
		// Don't drop the cookies over one config response: ConnectWithAuthRecovery confirms the session with
		// the bounded auth recovery first, and the session is invalidated (GMLoggedOutNoEmailInConfig) only
		// if the email doesn't come back.
		zerolog.Ctx(ctx).Warn().Msg("No email in config, confirming the session before invalidating it")
	}
	err = gc.Client.ConnectWithAuthRecovery(ctx)
	if err != nil && !gc.invalidateSessionIfCredentialError(ctx, err) {
		gc.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      GMConnectionFailed,
			Info: map[string]any{
				"go_error": err.Error(),
			},
		})
	}
}

func (gc *GMClient) deleteEmptyIDPortal(ctx context.Context) {
	portalKey := gc.MakePortalKey("")
	portal, err := gc.Main.br.GetExistingPortalByKey(ctx, portalKey)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to check for portal with empty conversation ID")
		return
	} else if portal == nil {
		return
	}
	zerolog.Ctx(ctx).Info().
		Stringer("portal_mxid", portal.MXID).
		Msg("Deleting portal with empty conversation ID")
	if portal.MXID == "" {
		err = portal.Delete(ctx)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to delete roomless portal with empty conversation ID")
		}
		return
	}
	gc.Main.br.QueueRemoteEvent(gc.UserLogin, &simplevent.ChatDelete{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatDelete,
			PortalKey: portalKey,
		},
		OnlyForMe: true,
	})
}

// Disconnect is called by bridgev2, e.g. before deleting the login. On a client that a re-login replaced,
// it disconnects the replacement, as bridgev2 may still hold the old client.
func (gc *GMClient) Disconnect() {
	gc.sessionLock.Lock()
	gc.stopped = true
	next := gc.successor
	if next == nil {
		gc.disconnect()
	}
	gc.sessionLock.Unlock()
	if next != nil {
		next.Disconnect()
	}
}

// disconnect stops the client's connection and the work that belongs to it.
func (gc *GMClient) disconnect() {
	if scope := gc.scope.Swap(nil); scope != nil {
		scope.cancel()
	}
	gc.stopSessionSave()
	gc.reactivate.stop()
	gc.stopSIMRefresh()
	if worker := gc.messageQueueWorker.Swap(nil); worker != nil {
		worker.cancel()
	}
	gc.longPollingError = errors.New("not connected")
	gc.PhoneResponding = true
	gc.batteryLow = false
	gc.SwitchedToGoogleLogin = false
	gc.ready = false
	gc.browserInactiveType = ""
	if cli := gc.Client; cli != nil {
		cli.Disconnect()
	}
}

func (gc *GMClient) ResetClient() {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	if gc.replaced.Load() {
		return
	}
	gc.disconnect()
	if cli := gc.Client; cli != nil {
		cli.SetEventHandler(nil)
		gc.Client = nil
	}
	gc.NewClient()
}

func (gc *GMClient) NewClient() {
	sess := gc.Meta.Session
	if sess != nil {
		gc.Client = libgm.NewClient(
			sess,
			gc.Meta.PublicPushKeys(),
			gc.UserLogin.Log.With().Str("component", "libgm").Logger(),
			gc.Main.br.GetHTTPClientSettings(),
		)
		gc.Client.SetPingInterval(gc.Main.Config.PingInterval)
		gc.Client.SetAlertTimeoutCount(gc.Main.Config.AlertTimeoutCount)
		gc.Client.SetDataReceiveCheckInterval(gc.Main.Config.DataReceiveCheckInterval)
		gc.Client.SetEventHandler(gc.handleGMEvent)
	}
}

func (gc *GMClient) IsLoggedIn() bool {
	return gc.Client.IsLoggedIn()
}

func (gc *GMClient) LogoutRemote(ctx context.Context) {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	if gc.replaced.Load() {
		return
	}
	if cli := gc.Client; cli != nil {
		err := cli.Unpair(ctx)
		if err != nil {
			zerolog.Ctx(ctx).Err(err).Msg("Failed to send unpair request")
		}
	}
	gc.disconnect()
	gc.Meta.Session = nil
	gc.Client = nil
}

func (gc *GMClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	participantID, err := gc.ParseUserID(userID)
	return err == nil && (participantID == "1" || gc.Meta.IsSelfParticipantID(participantID))
}

func (gc *GMClient) GetSIM(portal *bridgev2.Portal) *gmproto.SIMCard {
	return gc.selectPortalSIM(portal.Metadata.(*PortalMetadata)).Card()
}
