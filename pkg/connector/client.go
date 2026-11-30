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
	sessionLock            sync.Mutex
	eventLock              sync.RWMutex
	replaced               atomic.Bool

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
	login.Client = gcli
	return nil
}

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
	gcli.NewClient()
	return gcli, nil
}

func (gc *GMClient) Connect(ctx context.Context) {
	gc.sessionLock.Lock()
	defer gc.sessionLock.Unlock()
	if gc.replaced.Load() {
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

func (gc *GMClient) Disconnect() {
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
	gc.Disconnect()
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
	gc.Disconnect()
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
