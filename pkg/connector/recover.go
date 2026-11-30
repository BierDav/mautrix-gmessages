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
	"cmp"
	"context"
	"fmt"
	"html"
	"slices"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/protobuf/proto"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-gmessages/pkg/libgm"
	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
	"go.mau.fi/mautrix-gmessages/pkg/phoneagent"
)

const (
	// missedRecoveryFetchCount is how many of a conversation's newest messages are fetched to find
	// the ones Google Messages didn't deliver live.
	missedRecoveryFetchCount = 25
	// missedRecoveryWindow is how old a missing message may be to be bridged by the recovery: as
	// old as the SMS events that are checked. Older gaps are left to backfill.
	missedRecoveryWindow = phoneagent.MaxSMSAge + phoneagent.MatchTolerance
)

type missingMessage struct {
	msg *gmproto.Message
	// late is set if newer messages are bridged already, so the message lands out of order.
	late bool
}

// findMissingMessages picks the messages to recover from a conversation's newest messages (in any
// order): the ones not bridged yet (by message ID) within the recovery window, oldest first,
// whether or not they're older than the newest bridged message.
func findMissingMessages(msgs []*gmproto.Message, isBridged func(msgID string) bool, latestBridged, cutoff time.Time) []missingMessage {
	var missing []missingMessage
	for _, msg := range msgs {
		ts := time.UnixMicro(msg.GetTimestamp())
		status := msg.GetMessageStatus().GetStatus()
		switch {
		case msg.GetMessageID() == "" || ts.Before(cutoff):
			continue
		case status == gmproto.MessageStatusType_MESSAGE_DELETED || isTombstone(status):
			continue
		case isBridged(msg.GetMessageID()):
			continue
		}
		missing = append(missing, missingMessage{msg: msg, late: !latestBridged.IsZero() && ts.Before(latestBridged)})
	}
	slices.SortStableFunc(missing, func(a, b missingMessage) int {
		return cmp.Compare(a.msg.GetTimestamp(), b.msg.GetTimestamp())
	})
	return missing
}

// recoverMissedMessages bridges the messages of a conversation that Google Messages didn't deliver
// live, after the phone agent reported an SMS that no bridged message matched. A resync with
// backfill doesn't do: it only fetches messages after the newest bridged one, which skips a missed
// message when a newer one arrived in time. Matrix rooms can't take messages in the middle of
// their history, so late messages are sent as new messages with a note giving their time.
func (gc *GMClient) recoverMissedMessages(ctx context.Context, portal *bridgev2.Portal, convID string) {
	log := zerolog.Ctx(ctx).With().Str("conversation_id", convID).Logger()
	ctx = log.WithContext(ctx)
	cli := gc.Client
	if cli == nil {
		return
	}
	resp, err := cli.FetchMessages(ctx, convID, missedRecoveryFetchCount, nil)
	if err != nil {
		log.Err(err).Msg("Failed to fetch messages to recover missed SMS")
		return
	}
	latest, err := gc.Main.br.DB.Message.GetLastPartAtOrBeforeTime(ctx, portal.PortalKey, time.Now().Add(time.Minute))
	if err != nil {
		log.Err(err).Msg("Failed to get newest bridged message to recover missed SMS")
		return
	}
	var latestTS time.Time
	if latest != nil {
		latestTS = latest.Timestamp
	}
	isBridged := func(msgID string) bool {
		if gc.wereMessagesQueued(convID, msgID) {
			// Google Messages pushed it after all: it's on its way to the room
			return true
		}
		existing, err := gc.Main.br.DB.Message.GetAllPartsByID(ctx, portal.Receiver, gc.MakeMessageID(msgID))
		if err != nil {
			log.Err(err).Str("message_id", msgID).Msg("Failed to check if message is bridged")
			// Don't risk bridging it twice
			return true
		}
		return len(existing) > 0
	}
	missing := findMissingMessages(resp.GetMessages(), isBridged, latestTS, time.Now().Add(-missedRecoveryWindow))
	for _, msg := range resp.GetMessages() {
		gc.recordSeenMessage(ctx, msg)
	}
	if len(missing) == 0 {
		log.Info().Int("fetched_count", len(resp.GetMessages())).
			Msg("No missing messages found in conversation of missed SMS")
		return
	}
	for _, m := range missing {
		log.Info().
			Str("message_id", m.msg.GetMessageID()).
			Time("message_ts", time.UnixMicro(m.msg.GetTimestamp())).
			Bool("late", m.late).
			Msg("Bridging message Google Messages didn't deliver live")
		rawData, _ := proto.Marshal(m.msg)
		gc.Main.br.QueueRemoteEvent(gc.UserLogin, &MessageEvent{
			WrappedMessage: &libgm.WrappedMessage{Message: m.msg, Data: rawData},
			g:              gc,
			recoveredLate:  m.late,
		})
	}
}

// keepDelayedNote decides, right before a recovered message is sent, whether it still gets the
// note with its original time: not if its live event was pushed meanwhile (the message just came
// late, and is bridged once either way), and only if a newer message is bridged.
func keepDelayedNote(pushedLive bool, msgTS, latestBridged time.Time) bool {
	return !pushedLive && !latestBridged.IsZero() && msgTS.Before(latestBridged)
}

// recoveredMessageDelayed re-checks keepDelayedNote for a recovered message against the database.
func (gc *GMClient) recoveredMessageDelayed(ctx context.Context, portal *bridgev2.Portal, msg *gmproto.Message) bool {
	if gc.wereMessagesQueued(msg.GetConversationID(), msg.GetMessageID()) {
		return false
	}
	latest, err := gc.Main.br.DB.Message.GetLastPartAtOrBeforeTime(ctx, portal.PortalKey, time.Now().Add(time.Minute))
	if err != nil {
		zerolog.Ctx(ctx).Err(err).Msg("Failed to get newest bridged message to check if recovered message is late")
		// As the recovery found it
		return true
	} else if latest == nil {
		return false
	}
	return keepDelayedNote(false, time.UnixMicro(msg.GetTimestamp()), latest.Timestamp)
}

// annotateDelayed adds a note with the original time to a message bridged after newer ones.
func annotateDelayed(cm *bridgev2.ConvertedMessage, ts time.Time) {
	if cm == nil {
		return
	}
	note := fmt.Sprintf("(delayed, originally sent at %s)", ts.Local().Format("2006-01-02 15:04:05 MST"))
	for _, part := range cm.Parts {
		if part.DontBridge || part.Content == nil {
			continue
		}
		content := part.Content
		switch content.MsgType {
		case event.MsgText, event.MsgNotice, event.MsgEmote:
			content.Body += "\n\n" + note
			if content.Format == event.FormatHTML {
				content.FormattedBody += "<br><br><em>" + html.EscapeString(note) + "</em>"
			}
		default:
			// Media: the note becomes (or extends) the caption
			if content.FileName == "" {
				content.FileName = content.Body
			}
			if content.Body == "" || content.Body == content.FileName {
				content.Body = note
				content.Format, content.FormattedBody = "", ""
			} else {
				content.Body += "\n\n" + note
				if content.Format == event.FormatHTML {
					content.FormattedBody += "<br><br><em>" + html.EscapeString(note) + "</em>"
				}
			}
		}
		if part.Extra == nil {
			part.Extra = make(map[string]any)
		}
		part.Extra["fi.mau.gmessages.delayed"] = map[string]any{"original_ts": ts.UnixMilli()}
		return
	}
}
