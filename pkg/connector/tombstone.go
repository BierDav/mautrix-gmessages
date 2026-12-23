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
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func isTombstone(status gmproto.MessageStatusType) bool {
	return status >= 200 && status < 300
}

type tombstoneInfo struct {
	// Text is used when the phone doesn't send any text. %s is replaced with the participant's name.
	Text string
	// Protocol marks the tombstones that bridge_tombstones: protocol keeps: SMS/MMS/RCS/encryption
	// switches, conversation type changes and SIM/identity changes.
	Protocol bool
	// FromParticipant tombstones are sent by the participant's ghost if the message names a participant
	// who isn't the user. All others are sent by the bridge bot. Joins and leaves stay with the bot,
	// as sending them as the ghost would make it join the room again.
	FromParticipant bool
	// SIMChange tombstones make the bridge refresh the SIM of the room.
	SIMChange bool
}

const someone = "Someone"

// tombstones maps every known tombstone status to how it's bridged. The texts are the bridge's own;
// Google Messages renders these events on the phone and in the web app without sending text.
var tombstones = map[gmproto.MessageStatusType]tombstoneInfo{
	gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_JOINED:                                                      {Text: "%s joined the conversation"},
	gmproto.MessageStatusType_TOMBSTONE_PARTICIPANT_LEFT:                                                        {Text: "%s left the conversation"},
	gmproto.MessageStatusType_TOMBSTONE_SELF_LEFT:                                                               {Text: "You left the conversation"},
	gmproto.MessageStatusType_TOMBSTONE_RCS_GROUP_CREATED:                                                       {Text: "RCS group chat created", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_MMS_GROUP_CREATED:                                                       {Text: "MMS group chat created", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_SMS_BROADCAST_CREATED:                                                   {Text: "SMS broadcast created: replies come in separately", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_ONE_ON_ONE_SMS_CREATED:                                                  {Text: "Texting via SMS/MMS", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_ONE_ON_ONE_RCS_CREATED:                                                  {Text: "Chatting via RCS", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_SWITCH_TO_GROUP_MMS:                                                     {Text: "Now sending as a group MMS", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_SWITCH_TO_BROADCAST_SMS:                                                 {Text: "Now sending as separate SMS to each person", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_SHOW_LINK_PREVIEWS:                                                      {Text: "Link previews are shown in this conversation"},
	gmproto.MessageStatusType_TOMBSTONE_GROUP_RENAMED_LOCAL:                                                     {Text: "Group renamed on this phone"},
	gmproto.MessageStatusType_TOMBSTONE_VERIFIED_SMS_APPLICABLE:                                                 {Text: "Messages from this business are verified"},
	gmproto.MessageStatusType_TOMBSTONE_ENCRYPTED_ONE_ON_ONE_RCS_CREATED:                                        {Text: "Chatting via RCS with end-to-end encryption", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT:                                                 {Text: "Now texting via SMS/MMS", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_RCS:                                                  {Text: "Now chatting via RCS", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_ENCRYPTED_RCS:                                        {Text: "Now chatting via RCS with end-to-end encryption", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_GROUP_RENAMED_GLOBAL:                                                    {Text: "%s renamed the group"},
	gmproto.MessageStatusType_TOMBSTONE_GROUP_NAME_CLEARED_GLOBAL:                                               {Text: "%s removed the group name"},
	gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_ENCRYPTED_RCS_INFO:                                   {Text: "Messages are now end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_TOMBSTONE_SELF_REMOVED_FROM_GROUP:                                                 {Text: "You were removed from the group"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PARTICIPANT_REMOVED_FROM_GROUP:                           {Text: "%s was removed from the group"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SMS_NORM_PARTICIPANT_UPGRADED:                            {Text: "%s can now chat via RCS", Protocol: true, FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RCS_NORM_PARTICIPANT_UPGRADED:                            {Text: "%s can now chat via RCS", Protocol: true, FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_RCS_NORM_PARTICIPANT_UPGRADED:                  {Text: "%s can now chat with end-to-end encryption", Protocol: true, FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_GROUP_PARTICIPANT_JOINED:                       {Text: "%s joined the conversation"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_GROUP_PARTICIPANT_JOINED_INFO:                  {Text: "%s joined and can only see messages sent from now on"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_GROUP_PARTICIPANT_LEFT:                         {Text: "%s left the conversation"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_GROUP_SELF_LEFT:                                {Text: "You left the conversation"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ENCRYPTED_GROUP_CREATED:                                  {Text: "End-to-end encrypted group chat created", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SELF_REMOVED_FROM_ENCRYPTED_GROUP:                        {Text: "You were removed from the group"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PARTICIPANT_REMOVED_FROM_ENCRYPTED_GROUP:                 {Text: "%s was removed from the group"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SUGGESTION_SHORTCUT_STAR_TOOLSTONE:                       {Text: "Tip: star a message on the phone to find it again later"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_GROUP_PROTOCOL_SWITCH_RCS_TO_E2EE:                        {Text: "This group is now end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_GROUP_PROTOCOL_SWITCH_E2EE_TO_RCS:                        {Text: "This group is no longer end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PROTOCOL_SWITCH_TEXT_TO_E2EE:                             {Text: "Now chatting via RCS with end-to-end encryption", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PROTOCOL_SWITCH_E2EE_TO_TEXT:                             {Text: "Now texting via SMS/MMS: messages are no longer end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PROTOCOL_SWITCH_RCS_TO_E2EE:                              {Text: "Messages are now end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PROTOCOL_SWITCH_E2EE_TO_RCS:                              {Text: "Messages are no longer end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_EDUCATION:                                      {Text: "Texting via satellite: messages may take longer to send"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RBM_SIM_SWITCH:                                           {Text: "This business chat moved to another SIM", Protocol: true, SIMChange: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RBM_PRIVACY_NOTICE:                                       {Text: "This is a business chat: the business can see what you send here"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PENPAL_CONVERSATION_NOTICE:                               {Text: "This is a conversation with an automated assistant"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MEET_OTHER_PARTICIPANT_REACHABLE:                         {Text: "%s can be reached by video call", FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MISSED_VIDEO_CALL:                                        {Text: "Missed video call", FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PARTICIPANT_THEME_CHANGE:                                 {Text: "%s changed the chat theme", FromParticipant: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_END_OF_EMERGENCY_SUCCESS_HELP_STILL_NEEDED:     {Text: "Emergency satellite session ended: help is still needed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_END_OF_EMERGENCY_SUCCESS_HELP_NO_LONGER_NEEDED: {Text: "Emergency satellite session ended: help is no longer needed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_END_OF_EMERGENCY_FAILURE_HELP_STILL_NEEDED:     {Text: "Emergency satellite session failed: help is still needed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_END_OF_EMERGENCY_FAILURE_HELP_NO_LONGER_NEEDED: {Text: "Emergency satellite session failed: help is no longer needed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_END_OF_EMERGENCY_UNEXPECTED_END:                {Text: "Emergency satellite session ended unexpectedly"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SATELLITE_MESSAGING_TOOLSTONE:                            {Text: "Texting via satellite"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_GROUP_PROTOCOL_SWITCH_E2EE_TO_MMS:                        {Text: "This group now uses MMS: messages are no longer end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_PENPAL_PROACTIVE_MESSAGE_NOTICE:                          {Text: "The automated assistant started this conversation"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SUGGESTION_POSSIBLE_SCAM_TOOLSTONE:                       {Text: "Warning: this conversation may be a scam"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_UNSUBSCRIBE_SENT:                                 {Text: "Unsubscribe request sent"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_SUBSCRIBE_SENT:                                   {Text: "Subscribe request sent"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_UNSUBSCRIBE_CONFIRMED:                            {Text: "Unsubscribed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_SUBSCRIBE_CONFIRMED:                              {Text: "Subscribed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_ACTIVE_SELF_IDENTITY_CHANGED:                             {Text: "This conversation now uses another SIM or number of yours", Protocol: true, SIMChange: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_GROUP_ICON_CHANGED_GLOBAL:                                {Text: "%s changed the group icon"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_GROUP_ICON_CLEARED_GLOBAL:                                {Text: "%s removed the group icon"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_UNSUBSCRIBE_ERROR:                                {Text: "Couldn't unsubscribe"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_SUBSCRIBE_ERROR:                                  {Text: "Couldn't subscribe"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_EMERGENCY_CONVERSATION_CREATED:                           {Text: "Emergency conversation started"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_SENSITIVE_CONTENT_WARNING_TOOLSTONE:                      {Text: "Warning: this conversation may contain sensitive content"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_UNSUBSCRIBE_CONFIRMED_NO_LINK:                    {Text: "Unsubscribed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_SUBSCRIBE_CONFIRMED_NO_LINK:                      {Text: "Subscribed"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_EMERGENCY_QUESTIONNAIRE:                                  {Text: "Emergency questionnaire"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_UNSUBSCRIBE_SENT_NO_LINK:                         {Text: "Unsubscribe request sent"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CHATBOT_SUBSCRIBE_SENT_NO_LINK:                           {Text: "Subscribe request sent"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RCS_GROUP_JOINED_BY_LINK:                                 {Text: "%s joined with an invite link"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_INVITE_LINK_ENABLED:                                      {Text: "Invite link turned on"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_INVITE_LINK_DISABLED:                                     {Text: "Invite link turned off"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_INVITE_LINK_RESET_MANUALLY:                               {Text: "Invite link reset"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_INVITE_LINK_RESET_AUTOMATICALLY:                          {Text: "Invite link reset automatically"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_MLS:                                                      {Text: "Messages are end-to-end encrypted", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RCS_GROUP_SELF_CREATED:                                   {Text: "You created the group", Protocol: true},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_CUSTOM_CARD:                                              {Text: "Conversation card (open Google Messages to view it)"},
	gmproto.MessageStatusType_MESSAGE_STATUS_TOMBSTONE_RBM_INCOMING_CONVERSATION_CREATED:                        {Text: "Business chat started"},
}

func getTombstoneInfo(status gmproto.MessageStatusType) (tombstoneInfo, bool) {
	info, ok := tombstones[status]
	return info, ok
}

// shouldBridgeTombstone says whether a tombstone status is bridged in the given mode.
// Unknown tombstones (newer than this table) are bridged only in "all" mode.
func shouldBridgeTombstone(mode TombstoneMode, status gmproto.MessageStatusType) bool {
	switch mode {
	case TombstoneModeNone:
		return false
	case TombstoneModeProtocol:
		info, ok := tombstones[status]
		return ok && info.Protocol
	default:
		return true
	}
}

// tombstoneText returns the text to bridge for a tombstone when the phone sent none.
// participantName may be empty, in which case a generic name is used.
func tombstoneText(status gmproto.MessageStatusType, participantName string) string {
	info, ok := tombstones[status]
	if !ok {
		return "Conversation event: " + humanizeStatusName(status)
	}
	if !strings.Contains(info.Text, "%s") {
		return info.Text
	}
	if participantName == "" {
		participantName = someone
	}
	return strings.Replace(info.Text, "%s", participantName, 1)
}

func humanizeStatusName(status gmproto.MessageStatusType) string {
	name := status.String()
	if _, ok := gmproto.MessageStatusType_name[int32(status)]; !ok {
		return "unknown (" + name + ")"
	}
	name = strings.TrimPrefix(name, "MESSAGE_STATUS_")
	name = strings.TrimPrefix(name, "TOMBSTONE_")
	return strings.ToLower(strings.ReplaceAll(name, "_", " "))
}

// convertTombstone turns a tombstone into a notice, generating the text if the phone sent none.
func (gc *GMClient) convertTombstone(ctx context.Context, msg *gmproto.Message, textPart *bridgev2.ConvertedMessagePart) *bridgev2.ConvertedMessagePart {
	status := msg.GetMessageStatus().GetStatus()
	if textPart == nil {
		var name string
		if msg.GetParticipantID() != "" && !gc.Meta.IsSelfParticipantID(msg.GetParticipantID()) {
			name = gc.participantName(ctx, msg.GetConversationID(), msg.GetParticipantID())
		}
		textPart = &bridgev2.ConvertedMessagePart{
			Type:    event.EventMessage,
			Content: &event.MessageEventContent{Body: tombstoneText(status, name)},
			DBMetadata: &MessageMetadata{
				Type:        status,
				MessageType: msg.GetType(),
			},
		}
	}
	textPart.Content.MsgType = event.MsgNotice
	if textPart.Extra == nil {
		textPart.Extra = make(map[string]any)
	}
	textPart.Extra["fi.mau.gmessages.tombstone"] = status.String()
	return textPart
}

// participantName returns a conversation participant's name from the cached chat info, without
// asking the phone.
func (gc *GMClient) participantName(ctx context.Context, convID, participantID string) string {
	chatInfo := gc.getChatInfoWithFetch(context.WithValue(ctx, contextKeyNoFetch, true), convID)
	for _, pcp := range chatInfo.GetParticipants() {
		if pcp.GetID().GetParticipantID() != participantID {
			continue
		}
		for _, name := range []string{pcp.GetFullName(), pcp.GetFirstName(), pcp.GetFormattedNumber(), pcp.GetID().GetNumber()} {
			if name != "" {
				return name
			}
		}
	}
	return ""
}
