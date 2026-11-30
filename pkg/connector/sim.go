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
	"fmt"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

func (gc *GMClient) agentSIMs() *phoneagent.SIMsEvent {
	if agent := gc.Main.phoneAgent; agent != nil {
		return agent.SIMs()
	}
	return nil
}

func (gc *GMClient) simList() []*simEntry {
	return buildSIMList(gc.Meta.GetSIMs(), gc.agentSIMs())
}

// selectPortalSIM returns the SIM a portal sends from right now.
func (gc *GMClient) selectPortalSIM(meta *PortalMetadata) simSelection {
	return selectSIM(gc.simList(), gc.agentSIMs(), meta.SIMOverride, meta.SIMOverrideNumber, meta.OutgoingID)
}

func portalSIMShown(meta *PortalMetadata, sel simSelection) bool {
	id, label := "", ""
	if sel.SIM != nil {
		id, label = sel.SIM.ParticipantID, sel.SIM.Describe()
	}
	return meta.SIMID == id && meta.SIMLabel == label && meta.SIMNoticeKey == sel.NoticeKey()
}

// applyPortalSIM stores the SIM a portal sends from in its metadata, and tells the room when it
// starts or stops falling back to another SIM. It must run in the portal's event loop.
func (gc *GMClient) applyPortalSIM(ctx context.Context, portal *bridgev2.Portal, sel simSelection) (changed bool) {
	if sel.SIM == nil && !sel.Fallback {
		// No SIMs known yet
		return false
	}
	meta := portal.Metadata.(*PortalMetadata)
	id, label := "", ""
	if sel.SIM != nil {
		id, label = sel.SIM.ParticipantID, sel.SIM.Describe()
	}
	if meta.SIMID != id || meta.SIMLabel != label {
		zerolog.Ctx(ctx).Info().
			Str("prev_sim_id", meta.SIMID).
			Str("sim_id", id).
			Str("sim_label", label).
			Str("sim_source", string(sel.Source)).
			Bool("sim_fallback", sel.Fallback).
			Msg("Room's SIM changed")
		meta.SIMID, meta.SIMLabel = id, label
		changed = true
	}
	key := sel.NoticeKey()
	if key != meta.SIMNoticeKey {
		if key != "" {
			gc.sendSIMNotice(ctx, portal, sel.FallbackReason())
		} else if meta.SIMNoticeKey != "" && sel.SIM != nil {
			gc.sendSIMNotice(ctx, portal, fmt.Sprintf("Messages are sent from the %s, %s, again.", sel.Source, sel.SIM.Describe()))
		}
		meta.SIMNoticeKey = key
		changed = true
	}
	return changed
}

func (gc *GMClient) sendSIMNotice(ctx context.Context, portal *bridgev2.Portal, text string) {
	if portal.MXID == "" || text == "" {
		return
	}
	_, err := gc.Main.br.Bot.SendMessage(ctx, portal.MXID, event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: text},
		Raw:    map[string]any{"fi.mau.gmessages.sim_notice": true},
	}, nil)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to send SIM notice")
	}
}

// simChatInfo makes a chat info update that shows the SIM a portal sends from, after setOverride
// (if not nil) has changed the room's SIM choice.
func (gc *GMClient) simChatInfo(portal *bridgev2.Portal, setOverride func(meta *PortalMetadata) bool) *bridgev2.ChatInfo {
	meta := *portal.Metadata.(*PortalMetadata)
	if setOverride != nil {
		setOverride(&meta)
	}
	info := &bridgev2.ChatInfo{
		ExtraUpdates: func(ctx context.Context, portal *bridgev2.Portal) bool {
			meta := portal.Metadata.(*PortalMetadata)
			changed := false
			if setOverride != nil {
				changed = setOverride(meta)
			}
			return gc.applyPortalSIM(ctx, portal, gc.selectPortalSIM(meta)) || changed
		},
	}
	gc.setSIMTopic(info, gc.selectPortalSIM(&meta))
	return info
}

func (gc *GMClient) setSIMTopic(info *bridgev2.ChatInfo, sel simSelection) {
	if !gc.Main.Config.SIMInTopic {
		return
	}
	if topic := simTopic(sel); topic != "" {
		info.Topic = &topic
	}
}

func (gc *GMClient) queueSIMUpdate(portalKey networkid.PortalKey, info *bridgev2.ChatInfo) {
	// Queue from another goroutine: with portal_event_buffer 0, queueing blocks on the portal's
	// event lock, which the caller may hold.
	go gc.Main.br.QueueRemoteEvent(gc.UserLogin, &simplevent.ChatInfoChange{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatInfoChange,
			PortalKey: portalKey,
			LogContext: func(c zerolog.Context) zerolog.Context {
				return c.Str("action", "update room SIM")
			},
		},
		ChatInfoChange: &bridgev2.ChatInfoChange{ChatInfo: info},
	})
}

// onSIMsChanged updates every room after Google Messages or the phone agent reported another SIM list.
func (gc *GMClient) onSIMsChanged(ctx context.Context) {
	if !gc.simRefreshRunning.CompareAndSwap(false, true) {
		gc.simRefreshAgain.Store(true)
		return
	}
	log := gc.UserLogin.Log.With().Str("action", "refresh room SIMs").Logger()
	go func() {
		defer gc.simRefreshRunning.Store(false)
		ctx := log.WithContext(context.WithoutCancel(ctx))
		for {
			gc.refreshAllPortalSIMs(ctx)
			if !gc.simRefreshAgain.Swap(false) {
				return
			}
		}
	}()
}

func (gc *GMClient) refreshAllPortalSIMs(ctx context.Context) {
	log := zerolog.Ctx(ctx)
	list := gc.simList()
	if len(list) == 0 {
		return
	}
	userPortals, err := gc.Main.br.DB.UserPortal.GetAllForLogin(ctx, gc.UserLogin.UserLogin)
	if err != nil {
		log.Err(err).Msg("Failed to get rooms to refresh SIMs")
		return
	}
	var updated int
	var stale []string
	for _, up := range userPortals {
		portal, err := gc.Main.br.GetExistingPortalByKey(ctx, up.Portal)
		if err != nil {
			log.Err(err).Stringer("portal_key", up.Portal).Msg("Failed to get portal to refresh SIM")
			continue
		} else if portal == nil || portal.MXID == "" {
			continue
		}
		meta := portal.Metadata.(*PortalMetadata)
		if entry := findSIM(list, meta.OutgoingID); meta.OutgoingID != "" && (entry == nil || !entry.Active) {
			// The phone may have moved the conversation to another SIM: ask it.
			if convID, err := gc.ParsePortalID(portal.ID); err == nil {
				stale = append(stale, convID)
			}
		}
		if !portalSIMShown(meta, gc.selectPortalSIM(meta)) {
			gc.queueSIMUpdate(portal.PortalKey, gc.simChatInfo(portal, nil))
			updated++
		}
	}
	log.Info().
		Int("sim_count", len(list)).
		Int("rooms_updated", updated).
		Int("conversations_to_refetch", len(stale)).
		Msg("Refreshed room SIMs after SIM list change")
	for _, convID := range stale {
		if ctx.Err() != nil {
			return
		}
		gc.refreshConversationSIM(ctx, convID)
		time.Sleep(time.Second)
	}
}

// refreshConversationSIM fetches a conversation from the phone to update the SIM its room sends from.
func (gc *GMClient) refreshConversationSIM(ctx context.Context, convID string) {
	cli := gc.Client
	if cli == nil || convID == "" || !gc.PhoneResponding {
		return
	}
	log := gc.UserLogin.Log.With().
		Str("action", "refresh conversation SIM").
		Str("conversation_id", convID).
		Logger()
	ctx = log.WithContext(ctx)
	conv, err := cli.GetConversation(ctx, convID)
	if err != nil || conv == nil {
		log.Warn().AnErr("fetch_error", err).Msg("Failed to fetch conversation to refresh its SIM")
		return
	}
	switch conv.GetStatus() {
	case gmproto.ConversationStatus_SPAM_FOLDER, gmproto.ConversationStatus_DELETED, gmproto.ConversationStatus_TRASH_FOLDER:
		return
	}
	gc.chatInfoCache.Set(convID, conv)
	info, err := gc.wrapChatInfo(ctx, conv)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to wrap conversation info to refresh its SIM")
		return
	}
	log.Debug().Str("default_outgoing_id", conv.GetDefaultOutgoingID()).Msg("Refreshing conversation SIM")
	gc.queueSIMUpdate(gc.portalKeyForConv(conv), info)
}

// existingPortalSIMChoice returns the SIM choice of a conversation's portal, if it exists.
func (gc *GMClient) existingPortalSIMChoice(ctx context.Context, conv *gmproto.Conversation) (override, overrideNumber string) {
	portal, err := gc.Main.br.GetExistingPortalByKey(ctx, gc.portalKeyForConv(conv))
	if err != nil || portal == nil {
		return "", ""
	}
	meta := portal.Metadata.(*PortalMetadata)
	return meta.SIMOverride, meta.SIMOverrideNumber
}

// messageProtocol says how a message was sent, from Google's message type
// (1 SMS, 2 downloaded MMS, 3 MMS not downloaded yet, others RCS).
func messageProtocol(msgType int64) string {
	switch msgType {
	case 0:
		return ""
	case 1:
		return phoneagent.ProtocolSMS
	case 2, 3:
		return phoneagent.ProtocolMMS
	default:
		return phoneagent.ProtocolRCS
	}
}

// addProtocolInfo adds the protocol and SIM of a message to its event content.
func (gc *GMClient) addProtocolInfo(ctx context.Context, portal *bridgev2.Portal, msg *gmproto.Message, part *bridgev2.ConvertedMessagePart) {
	if part.Extra == nil {
		part.Extra = make(map[string]any)
	}
	if protocol := messageProtocol(msg.GetType()); protocol != "" {
		part.Extra["fi.mau.gmessages.protocol"] = protocol
	}
	// Outgoing messages name the SIM they were sent from. Google doesn't say which SIM an
	// incoming message arrived on, so those get the conversation's SIM.
	simID := msg.GetParticipantID()
	source := "message"
	if !gc.Meta.IsSelfParticipantID(simID) {
		simID = portal.Metadata.(*PortalMetadata).OutgoingID
		source = "conversation"
	}
	if entry := findSIM(gc.simList(), simID); entry != nil {
		simInfo := map[string]any{
			"participant_id": entry.ParticipantID,
			"label":          entry.Label,
			"source":         source,
		}
		if entry.Number != "" {
			simInfo["number"] = entry.Number
		}
		part.Extra["fi.mau.gmessages.sim"] = simInfo
	}
}

// setPortalSIMOverride makes a conversation's room send from the given SIM, creating the portal row if needed.
func (gc *GMClient) setPortalSIMOverride(ctx context.Context, portalKey networkid.PortalKey, entry *simEntry) error {
	portal, err := gc.Main.br.GetPortalByKey(ctx, portalKey)
	if err != nil {
		return fmt.Errorf("failed to get portal to set its SIM: %w", err)
	}
	setOverride := func(meta *PortalMetadata) bool {
		changed := meta.SIMOverride != entry.ParticipantID || meta.SIMOverrideNumber != entry.Number
		meta.SIMOverride, meta.SIMOverrideNumber = entry.ParticipantID, entry.Number
		return changed
	}
	if portal.MXID != "" {
		// The room exists, so update it through its event loop
		gc.queueSIMUpdate(portalKey, gc.simChatInfo(portal, setOverride))
		return nil
	}
	if setOverride(portal.Metadata.(*PortalMetadata)) {
		err = portal.Save(ctx)
		if err != nil {
			return fmt.Errorf("failed to save portal SIM: %w", err)
		}
	}
	zerolog.Ctx(ctx).Info().
		Str("sim_id", entry.ParticipantID).
		Str("sim_label", entry.Describe()).
		Msg("New chat will send from the chosen SIM")
	return nil
}
