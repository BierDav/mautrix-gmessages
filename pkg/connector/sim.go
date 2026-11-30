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
	"sync"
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

// portalSIMState is a copy of the SIM fields of a portal's metadata. The portal's event loop
// writes them, and other goroutines (commands, the SIM refresh, phone agent callbacks) read them,
// so they're only read and written with GMClient.portalSIMLock held.
type portalSIMState struct {
	Override, OverrideNumber string
	OutgoingID               string
	SIMID, SIMLabel          string
	NoticeKey                string
}

func (gc *GMClient) portalSIMState(meta *PortalMetadata) portalSIMState {
	gc.portalSIMLock.Lock()
	defer gc.portalSIMLock.Unlock()
	return portalSIMState{
		Override:       meta.SIMOverride,
		OverrideNumber: meta.SIMOverrideNumber,
		OutgoingID:     meta.OutgoingID,
		SIMID:          meta.SIMID,
		SIMLabel:       meta.SIMLabel,
		NoticeKey:      meta.SIMNoticeKey,
	}
}

// updatePortalSIMMeta changes the SIM fields of a portal's metadata with portalSIMLock held.
func (gc *GMClient) updatePortalSIMMeta(meta *PortalMetadata, fn func(meta *PortalMetadata) bool) bool {
	gc.portalSIMLock.Lock()
	defer gc.portalSIMLock.Unlock()
	return fn(meta)
}

func (gc *GMClient) selectStateSIM(state portalSIMState) simSelection {
	return selectSIM(gc.simList(), gc.agentSIMs(), state.Override, state.OverrideNumber, state.OutgoingID)
}

// selectPortalSIM returns the SIM a portal sends from right now.
func (gc *GMClient) selectPortalSIM(meta *PortalMetadata) simSelection {
	return gc.selectStateSIM(gc.portalSIMState(meta))
}

func portalSIMShown(state portalSIMState, sel simSelection) bool {
	id, label := "", ""
	if sel.SIM != nil {
		id, label = sel.SIM.ParticipantID, sel.SIM.Describe()
	}
	return state.SIMID == id && state.SIMLabel == label && state.NoticeKey == sel.NoticeKey()
}

// applyPortalSIM stores the SIM a portal sends from in its metadata, and tells the room when it
// starts or stops falling back to another SIM. It must run in the portal's event loop.
func (gc *GMClient) applyPortalSIM(ctx context.Context, portal *bridgev2.Portal, sel simSelection) (changed bool) {
	if sel.SIM == nil && !sel.NoSIM {
		// No SIMs known yet
		return false
	}
	meta := portal.Metadata.(*PortalMetadata)
	id, label := "", ""
	if sel.SIM != nil {
		id, label = sel.SIM.ParticipantID, sel.SIM.Describe()
	}
	var prevKey string
	changed = gc.updatePortalSIMMeta(meta, func(meta *PortalMetadata) bool {
		prevKey = meta.SIMNoticeKey
		if meta.SIMID == id && meta.SIMLabel == label {
			return false
		}
		zerolog.Ctx(ctx).Info().
			Str("prev_sim_id", meta.SIMID).
			Str("sim_id", id).
			Str("sim_label", label).
			Str("sim_source", string(sel.Source)).
			Bool("sim_fallback", sel.Fallback).
			Bool("no_sim", sel.NoSIM).
			Msg("Room's SIM changed")
		meta.SIMID, meta.SIMLabel = id, label
		return true
	})
	key := sel.NoticeKey()
	if key == prevKey {
		return changed
	}
	var text string
	if key != "" {
		text = sel.Notice()
	} else if sel.SIM != nil {
		text = fmt.Sprintf("Messages are sent from the %s, %s, again.", sel.Source, sel.SIM.Describe())
	}
	// The room is only told once about each change, so the change is only recorded once the room
	// was told: without a room yet, or after a failed send, the notice goes out next time.
	if text != "" && !gc.sendSIMNotice(ctx, portal, text) {
		return changed
	}
	gc.updatePortalSIMMeta(meta, func(meta *PortalMetadata) bool {
		meta.SIMNoticeKey = key
		return true
	})
	return true
}

// sendSIMNotice sends a notice to a portal's room and says whether it was sent.
func (gc *GMClient) sendSIMNotice(ctx context.Context, portal *bridgev2.Portal, text string) bool {
	if portal.MXID == "" || text == "" {
		return false
	}
	_, err := gc.Main.br.Bot.SendMessage(ctx, portal.MXID, event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: text},
		Raw:    map[string]any{"fi.mau.gmessages.sim_notice": true},
	}, nil)
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to send SIM notice")
		return false
	}
	return true
}

// simChatInfo makes a chat info update that shows the SIM a portal sends from, after setOverride
// (if not nil) has changed the room's SIM choice.
func (gc *GMClient) simChatInfo(portal *bridgev2.Portal, setOverride func(meta *PortalMetadata) bool) *bridgev2.ChatInfo {
	state := gc.portalSIMState(portal.Metadata.(*PortalMetadata))
	if setOverride != nil {
		meta := &PortalMetadata{SIMOverride: state.Override, SIMOverrideNumber: state.OverrideNumber}
		setOverride(meta)
		state.Override, state.OverrideNumber = meta.SIMOverride, meta.SIMOverrideNumber
	}
	info := &bridgev2.ChatInfo{
		ExtraUpdates: func(ctx context.Context, portal *bridgev2.Portal) bool {
			meta := portal.Metadata.(*PortalMetadata)
			changed := false
			if setOverride != nil {
				changed = gc.updatePortalSIMMeta(meta, setOverride)
			}
			return gc.applyPortalSIM(ctx, portal, gc.selectPortalSIM(meta)) || changed
		},
	}
	gc.setSIMTopic(info, gc.selectStateSIM(state))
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

// queueSIMUpdate queues a SIM update into the portal's event loop. With portal_event_buffer 0 it
// is handled before this returns, so it must not be called while holding the portal's event lock
// (i.e. from the portal's event loop).
func (gc *GMClient) queueSIMUpdate(portalKey networkid.PortalKey, info *bridgev2.ChatInfo) bridgev2.EventHandlingResult {
	return gc.Main.br.QueueRemoteEvent(gc.UserLogin, &simplevent.ChatInfoChange{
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

// simUpdateTimeout is how long commands wait for a room's SIM change to be applied.
const simUpdateTimeout = 30 * time.Second

// applySIMUpdate changes a room's SIM choice in its event loop and waits until that's done, so
// that messages sent afterwards already use the new SIM. It must not be called from the portal's
// event loop.
func (gc *GMClient) applySIMUpdate(ctx context.Context, portal *bridgev2.Portal, setOverride func(meta *PortalMetadata) bool) error {
	info := gc.simChatInfo(portal, setOverride)
	done := make(chan struct{})
	var once sync.Once
	update := info.ExtraUpdates
	info.ExtraUpdates = func(ctx context.Context, portal *bridgev2.Portal) bool {
		defer once.Do(func() { close(done) })
		return update(ctx, portal)
	}
	res := gc.queueSIMUpdate(portal.PortalKey, info)
	if !res.Success && !res.Queued {
		if res.Error != nil {
			return fmt.Errorf("room SIM update failed: %w", res.Error)
		}
		return errors.New("room SIM update was not handled")
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(simUpdateTimeout):
		return errors.New("timed out waiting for the room SIM update")
	}
}

// onSIMsChanged updates every room after Google Messages or the phone agent reported another SIM
// list. Changes that arrive while a refresh runs make it run again; Disconnect stops it.
func (gc *GMClient) onSIMsChanged(_ context.Context) {
	gc.simRefreshLock.Lock()
	defer gc.simRefreshLock.Unlock()
	gc.simRefreshPending = true
	if gc.simRefreshRunning {
		// The running loop picks it up, or if it was stopped, starts a new one as it exits
		return
	}
	gc.startSIMRefreshLocked()
}

// startSIMRefreshLocked starts the refresh loop, on a new context if the last one was cancelled.
// simRefreshLock must be held.
func (gc *GMClient) startSIMRefreshLocked() {
	if gc.simRefreshCtx == nil || gc.simRefreshCtx.Err() != nil {
		log := gc.UserLogin.Log.With().Str("action", "refresh room SIMs").Logger()
		gc.simRefreshCtx, gc.simRefreshCancel = context.WithCancel(log.WithContext(gc.Main.br.BackgroundCtx))
	}
	gc.simRefreshRunning = true
	go gc.simRefreshLoop(gc.simRefreshCtx)
}

func (gc *GMClient) simRefreshLoop(ctx context.Context) {
	refresh := gc.refreshAllPortalSIMs
	if gc.simRefreshFunc != nil {
		refresh = gc.simRefreshFunc
	}
	for {
		gc.simRefreshLock.Lock()
		// Checked and cleared under the same lock as onSIMsChanged sets it, so no change is lost
		if ctx.Err() != nil {
			gc.simRefreshRunning = false
			if gc.simRefreshPending {
				// A change arrived after stopSIMRefresh (i.e. after reconnecting) while this loop
				// was still finishing: refresh on a new context
				gc.startSIMRefreshLocked()
			}
			gc.simRefreshLock.Unlock()
			return
		} else if !gc.simRefreshPending {
			gc.simRefreshRunning = false
			gc.simRefreshLock.Unlock()
			return
		}
		gc.simRefreshPending = false
		gc.simRefreshLock.Unlock()
		refresh(ctx)
	}
}

// stopSIMRefresh cancels a running SIM refresh, e.g. after logging out. Changes not refreshed yet
// are dropped; the first settings after connecting again refresh every room anyway.
func (gc *GMClient) stopSIMRefresh() {
	gc.simRefreshLock.Lock()
	defer gc.simRefreshLock.Unlock()
	if gc.simRefreshCancel != nil {
		gc.simRefreshCancel()
		gc.simRefreshCtx, gc.simRefreshCancel = nil, nil
	}
	gc.simRefreshPending = false
	// Refresh on the first settings after connecting again
	gc.simRefreshedOnce.Store(false)
}

// simRefetchInterval spaces out the conversations fetched from the phone after a SIM list change.
const simRefetchInterval = time.Second

// simRoomUpdateTimeout is how long the SIM refresh waits for one room's update, so that a busy room
// doesn't hold up the others.
const simRoomUpdateTimeout = 10 * time.Second

var errSIMRoomUpdateTimeout = errors.New("timed out waiting for the room SIM update")

// waitBounded runs fn and waits until it returns, the context is done or the timeout passes. fn
// keeps running in the background in the last two cases.
func waitBounded(ctx context.Context, timeout time.Duration, fn func()) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errSIMRoomUpdateTimeout
	}
}

// queueSIMUpdateBounded queues a SIM update like queueSIMUpdate, but stops waiting for it after
// simRoomUpdateTimeout or when the context is done. It returns the context's error in that case.
func (gc *GMClient) queueSIMUpdateBounded(ctx context.Context, portalKey networkid.PortalKey, info *bridgev2.ChatInfo) error {
	err := waitBounded(ctx, simRoomUpdateTimeout, func() {
		gc.queueSIMUpdate(portalKey, info)
	})
	if errors.Is(err, errSIMRoomUpdateTimeout) {
		zerolog.Ctx(ctx).Warn().Stringer("portal_key", portalKey).
			Msg("Room SIM update is taking long, continuing with the next room")
		return nil
	}
	return err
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
		if ctx.Err() != nil {
			return
		}
		portal, err := gc.Main.br.GetExistingPortalByKey(ctx, up.Portal)
		if err != nil {
			log.Err(err).Stringer("portal_key", up.Portal).Msg("Failed to get portal to refresh SIM")
			continue
		} else if portal == nil || portal.MXID == "" {
			continue
		}
		state := gc.portalSIMState(portal.Metadata.(*PortalMetadata))
		if entry := findSIM(list, state.OutgoingID); state.OutgoingID != "" && (entry == nil || !entry.Active) {
			// The phone may have moved the conversation to another SIM: ask it.
			if convID, err := gc.ParsePortalID(portal.ID); err == nil {
				stale = append(stale, convID)
			}
		}
		if !portalSIMShown(state, gc.selectStateSIM(state)) {
			if gc.queueSIMUpdateBounded(ctx, portal.PortalKey, gc.simChatInfo(portal, nil)) != nil {
				return
			}
			updated++
		}
	}
	log.Info().
		Int("sim_count", len(list)).
		Int("rooms_updated", updated).
		Int("conversations_to_refetch", len(stale)).
		Msg("Refreshed room SIMs after SIM list change")
	for _, convID := range stale {
		gc.refreshConversationSIM(ctx, convID)
		select {
		case <-ctx.Done():
			return
		case <-time.After(simRefetchInterval):
		}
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
	_ = gc.queueSIMUpdateBounded(ctx, gc.portalKeyForConv(conv), info)
}

// existingPortalSIMChoice returns the SIM choice of a conversation's portal, if it exists.
func (gc *GMClient) existingPortalSIMChoice(ctx context.Context, conv *gmproto.Conversation) (override, overrideNumber string) {
	portal, err := gc.Main.br.GetExistingPortalByKey(ctx, gc.portalKeyForConv(conv))
	if err != nil || portal == nil {
		return "", ""
	}
	state := gc.portalSIMState(portal.Metadata.(*PortalMetadata))
	return state.Override, state.OverrideNumber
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
		simID = gc.portalSIMState(portal.Metadata.(*PortalMetadata)).OutgoingID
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

// setPortalSIMOverride makes a conversation's room send from the given SIM, creating the portal row
// if needed. If the room exists, the change is applied before this returns.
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
		return gc.applySIMUpdate(ctx, portal, setOverride)
	}
	if gc.updatePortalSIMMeta(portal.Metadata.(*PortalMetadata), setOverride) {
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
