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

package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

const (
	phoneStateCheckInterval = 3 * time.Second
	// simMismatchCheckDelay gives the phone time to move a conversation to the SIM a message
	// arrived on before the bridge says the room sends from another one.
	simMismatchCheckDelay = 20 * time.Second
	maxMissedResyncs      = 3
)

func (pac *PhoneAgentConfig) validate() error {
	switch {
	case pac.NtfyURL == "":
		return errors.New("ntfy_url is empty")
	case pac.ReadTopic == "" || pac.WriteTopic == "":
		return errors.New("read_topic and write_topic must be set")
	case pac.Phone == "":
		return errors.New("phone is empty")
	}
	return nil
}

// startPhoneAgent starts the link with the phone agent if it's enabled.
func (gc *GMConnector) startPhoneAgent() {
	cfg := gc.Config.PhoneAgent
	if !cfg.Enabled {
		return
	}
	log := gc.br.Log.With().Str("component", "phone agent").Logger()
	if err := cfg.validate(); err != nil {
		log.Error().Err(err).Msg("Phone agent is enabled but not configured, not starting it")
		return
	}
	gc.phoneAgent = phoneagent.New(phoneagent.Config{
		NtfyURL:            cfg.NtfyURL,
		ReadTopic:          cfg.ReadTopic,
		WriteTopic:         cfg.WriteTopic,
		Token:              cfg.Token,
		Phone:              cfg.Phone,
		DefaultCountryCode: cfg.DefaultCountryCode,
	}, &http.Client{}, log, phoneagent.Handlers{
		OnSIMs: func(ctx context.Context, evt *phoneagent.SIMsEvent) {
			for _, gcli := range gc.loadedClients() {
				gcli.onSIMsChanged(ctx)
			}
		},
		OnHealth: func(ctx context.Context, evt *phoneagent.HealthEvent, warningsChanged bool) {
			if !warningsChanged {
				return
			}
			for _, gcli := range gc.loadedClients() {
				if gcli.UserLogin.BridgeState.GetPrevUnsent().StateEvent == status.StateConnected {
					gcli.sendConnectedIfChanged()
				}
			}
		},
		OnMissed: func(ctx context.Context, evt *phoneagent.SMSEvent) {
			for _, gcli := range gc.loadedClients() {
				gcli.resyncMissedSMS(ctx, evt)
			}
		},
		OnMatched: func(ctx context.Context, evt *phoneagent.SMSEvent, msg *phoneagent.SeenMessage) {
			for _, gcli := range gc.loadedClients() {
				gcli.onSMSMatched(ctx, evt, msg)
			}
		},
	})
	ctx := log.WithContext(gc.br.BackgroundCtx)
	go gc.phoneAgent.Run(ctx)
	go gc.reportStatesToPhone(ctx)
	log.Info().Str("phone", cfg.Phone).Str("read_topic", cfg.ReadTopic).Msg("Started phone agent link")
}

// loadedClients returns the clients of all logins, sorted by login ID.
func (gc *GMConnector) loadedClients() []*GMClient {
	var clients []*GMClient
	for _, login := range gc.br.GetAllCachedUserLogins() {
		if gcli, ok := login.Client.(*GMClient); ok {
			clients = append(clients, gcli)
		}
	}
	slices.SortFunc(clients, func(a, b *GMClient) int {
		return strings.Compare(string(a.UserLogin.ID), string(b.UserLogin.ID))
	})
	return clients
}

// phoneStateFor maps a bridge state to the state the phone agent acts on. It returns false for
// states the phone doesn't need to know about (like connecting).
func phoneStateFor(state status.BridgeState) (phoneState, detail string, ok bool) {
	detail = state.Message
	if state.Error != "" {
		detail = strings.TrimSpace(fmt.Sprintf("%s: %s", state.Error, state.Message))
	}
	switch {
	case state.StateEvent == "":
		return "", "", false
	case state.Error == GMPhoneNotResponding:
		return phoneagent.StatePhoneNotResponding, detail, true
	case state.Error == GMBrowserInactive || state.Error == GMBrowserInactiveTimeout || state.Error == GMBrowserInactiveInactivity:
		return phoneagent.StateOtherBrowser, detail, true
	case state.StateEvent == status.StateConnected:
		return phoneagent.StateConnected, "", true
	case state.StateEvent == status.StateBadCredentials || state.StateEvent == status.StateLoggedOut:
		return phoneagent.StateUnpaired, detail, true
	case state.StateEvent == status.StateTransientDisconnect || state.StateEvent == status.StateUnknownError:
		return phoneagent.StateError, detail, true
	default:
		return "", "", false
	}
}

// reportStatesToPhone sends the bridge state of the first login to the phone whenever it changes.
// bridgev2 has no hook for sent states, so this watches the last sent state.
func (gc *GMConnector) reportStatesToPhone(ctx context.Context) {
	ticker := time.NewTicker(phoneStateCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		clients := gc.loadedClients()
		if len(clients) == 0 {
			continue
		}
		state, detail, ok := phoneStateFor(clients[0].UserLogin.BridgeState.GetPrev())
		if ok {
			gc.phoneAgent.ReportState(ctx, state, detail)
		}
	}
}

func (gc *GMClient) fillPhoneAgentState(state *status.BridgeState) {
	if agent := gc.Main.phoneAgent; agent != nil {
		state.Info["phone_agent"] = agent.Status()
	}
}

// conversationHashes returns h(number) of a conversation's other participants, from cached info.
func (gc *GMClient) conversationHashes(convID string) []string {
	agent := gc.Main.phoneAgent
	if agent == nil {
		return nil
	}
	if conv, ok := gc.chatInfoCache.Get(convID); ok {
		return participantHashes(conv, agent.HashNumber)
	}
	gc.dmsLock.Lock()
	dm := gc.dmsByConv[gc.MakePortalID(convID)]
	gc.dmsLock.Unlock()
	if dm != nil {
		phone, _ := splitDMDedupKey(dm.PhoneNumber)
		return []string{agent.HashNumber(phone)}
	}
	return nil
}

func participantHashes(conv *gmproto.Conversation, hash func(string) string) []string {
	var hashes []string
	for _, pcp := range conv.GetParticipants() {
		if pcp.GetIsMe() || !pcp.GetIsVisible() || pcp.GetID().GetNumber() == "" {
			continue
		}
		h := hash(pcp.GetID().GetNumber())
		if !slices.Contains(hashes, h) {
			hashes = append(hashes, h)
		}
	}
	return hashes
}

// recordSeenMessage tells the phone agent link about a message from Google Messages, so that SMS
// the phone reports can be matched with it.
func (gc *GMClient) recordSeenMessage(ctx context.Context, msg *gmproto.Message) {
	agent := gc.Main.phoneAgent
	if agent == nil {
		return
	}
	msgStatus := msg.GetMessageStatus().GetStatus()
	if msgStatus < 1 || msgStatus >= 200 {
		return
	}
	seen := &phoneagent.SeenMessage{
		ConversationID:    msg.GetConversationID(),
		MessageID:         msg.GetMessageID(),
		Timestamp:         time.UnixMicro(msg.GetTimestamp()),
		Outgoing:          msgStatus < 100,
		Protocol:          messageProtocol(msg.GetType()),
		ParticipantHashes: gc.conversationHashes(msg.GetConversationID()),
	}
	if seen.Outgoing {
		// Outgoing messages name the SIM they went out from
		if entry := findSIM(gc.simList(), msg.GetParticipantID()); entry != nil && entry.Agent != nil {
			seen.Sub = entry.Agent.Sub
		}
	}
	if evt := agent.AddSeen(seen); evt != nil {
		gc.onSMSMatched(ctx, evt, seen)
	}
}

// onSMSMatched checks an incoming SMS against the room's SIM: the phone agent knows which
// subscription it arrived on, Google Messages doesn't.
func (gc *GMClient) onSMSMatched(ctx context.Context, evt *phoneagent.SMSEvent, msg *phoneagent.SeenMessage) {
	if evt.Dir != phoneagent.DirIn || evt.Sub < 0 || msg.ConversationID == "" {
		return
	}
	go func() {
		select {
		case <-time.After(simMismatchCheckDelay):
		case <-ctx.Done():
			return
		}
		gc.checkSIMMismatch(ctx, evt, msg.ConversationID)
	}()
}

func (gc *GMClient) checkSIMMismatch(ctx context.Context, evt *phoneagent.SMSEvent, convID string) {
	log := zerolog.Ctx(ctx).With().Str("conversation_id", convID).Int("sub", evt.Sub).Logger()
	var arrivedOn *simEntry
	list := gc.simList()
	for _, entry := range list {
		if entry.Agent != nil && entry.Agent.Sub == evt.Sub {
			arrivedOn = entry
		}
	}
	if arrivedOn == nil {
		log.Debug().Msg("SMS arrived on a SIM Google Messages doesn't list")
		return
	}
	portal, err := gc.Main.br.GetExistingPortalByKey(ctx, gc.MakePortalKey(convID))
	if err != nil || portal == nil || portal.MXID == "" {
		return
	}
	state := gc.portalSIMState(portal.Metadata.(*PortalMetadata))
	sel := gc.selectStateSIM(state)
	if sel.SIM == nil || sel.SIM.ParticipantID == arrivedOn.ParticipantID || state.Override != "" {
		return
	}
	key := portal.PortalKey.String() + "|" + arrivedOn.ParticipantID + "|" + sel.SIM.ParticipantID
	if !gc.simMismatchNoticed.Add(key) {
		return
	}
	log.Info().
		Str("arrived_on", arrivedOn.ParticipantID).
		Str("room_sim", sel.SIM.ParticipantID).
		Msg("SMS arrived on another SIM than the room sends from")
	sent := gc.sendSIMNotice(ctx, portal, fmt.Sprintf(
		"This SMS arrived on SIM %d, %s, but replies go out from SIM %d, %s. Send `%s sim %d` to reply from SIM %d.",
		arrivedOn.Index, arrivedOn.Describe(), sel.SIM.Index, sel.SIM.Describe(),
		gc.Main.br.Config.CommandPrefix, arrivedOn.Index, arrivedOn.Index,
	))
	if !sent {
		// Tell the room next time
		gc.simMismatchNoticed.Remove(key)
	}
}

// resyncMissedSMS resyncs the conversation of an SMS that Google Messages didn't deliver.
func (gc *GMClient) resyncMissedSMS(ctx context.Context, evt *phoneagent.SMSEvent) {
	cli := gc.Client
	agent := gc.Main.phoneAgent
	// Like the regular resync: nothing while the session is down, retrying auth or inactive.
	if cli == nil || agent == nil || !gc.ready || !gc.PhoneResponding ||
		gc.longPollingError != nil || gc.browserInactiveType != "" {
		return
	}
	log := zerolog.Ctx(ctx).With().
		Str("action", "resync missed sms").
		Str("dir", evt.Dir).
		Int64("at", evt.At).
		Logger()
	ctx = log.WithContext(ctx)
	var candidates []*gmproto.Conversation
	for _, conv := range gc.chatInfoCache.Iter() {
		if phoneagent.AddrsMatch(evt.Addrs, participantHashes(conv, agent.HashNumber)) {
			candidates = append(candidates, conv)
		}
	}
	if len(candidates) == 0 {
		// Not a known conversation (or the cache is cold): look at the newest ones.
		resp, err := cli.ListConversations(ctx, &gmproto.ListConversationsRequest{
			Count:  25,
			Folder: gmproto.ListConversationsRequest_INBOX,
		})
		if err != nil {
			log.Err(err).Msg("Failed to list conversations to find missed SMS")
			return
		}
		for _, conv := range resp.GetConversations() {
			if phoneagent.AddrsMatch(evt.Addrs, participantHashes(conv, agent.HashNumber)) {
				candidates = append(candidates, conv)
			}
		}
	}
	candidates = preferConversationsOnSub(candidates, gc.simList(), evt.Sub)
	if len(candidates) == 0 {
		log.Warn().Msg("No conversation matches missed SMS")
		return
	}
	if len(candidates) > maxMissedResyncs {
		candidates = candidates[:maxMissedResyncs]
	}
	for _, conv := range candidates {
		fresh, err := cli.GetConversation(ctx, conv.GetConversationID())
		if err != nil || fresh == nil {
			log.Warn().AnErr("fetch_error", err).Str("conversation_id", conv.GetConversationID()).
				Msg("Failed to fetch conversation of missed SMS")
			continue
		}
		if gc.replaced.Load() {
			return
		}
		gc.chatInfoCache.Set(fresh.GetConversationID(), fresh)
		portal, err := gc.Main.br.GetExistingPortalByKey(ctx, gc.portalKeyForConv(fresh))
		if err != nil {
			log.Err(err).Str("conversation_id", fresh.GetConversationID()).Msg("Failed to get portal of missed SMS")
			continue
		} else if portal == nil || portal.MXID == "" {
			// No room yet: a resync creates it and backfills
			log.Info().Str("conversation_id", fresh.GetConversationID()).Msg("Resyncing conversation of missed SMS")
			gc.Main.br.QueueRemoteEvent(gc.UserLogin, &GMChatResync{
				g:             gc,
				Conv:          fresh,
				AllowBackfill: true,
			})
			continue
		}
		gc.recoverMissedMessages(ctx, portal, fresh.GetConversationID())
	}
}

// preferConversationsOnSub narrows conversations down to the ones on the SIM a message went
// through, if that leaves any.
func preferConversationsOnSub(convs []*gmproto.Conversation, list []*simEntry, sub int) []*gmproto.Conversation {
	if len(convs) < 2 || sub < 0 {
		return convs
	}
	var simID string
	for _, entry := range list {
		if entry.Agent != nil && entry.Agent.Sub == sub {
			simID = entry.ParticipantID
		}
	}
	if simID == "" {
		return convs
	}
	var onSub []*gmproto.Conversation
	for _, conv := range convs {
		if conv.GetDefaultOutgoingID() == simID {
			onSub = append(onSub, conv)
		}
	}
	if len(onSub) == 0 {
		return convs
	}
	return onSub
}
