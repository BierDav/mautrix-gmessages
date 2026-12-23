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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-gmessages/pkg/libgm/gmproto"
)

func gmMessage(id string, ts time.Time, status gmproto.MessageStatusType) *gmproto.Message {
	return &gmproto.Message{
		MessageID:     id,
		Timestamp:     ts.UnixMicro(),
		MessageStatus: &gmproto.MessageStatus{Status: status},
	}
}

// SMS A is missed, B arrives live before the phone agent's 2 minutes are up: B is the newest
// bridged message, and A must still be found behind it.
func TestFindMissingMessages(t *testing.T) {
	now := time.Now()
	a := gmMessage("a", now.Add(-3*time.Minute), gmproto.MessageStatusType_INCOMING_COMPLETE)
	b := gmMessage("b", now.Add(-2*time.Minute), gmproto.MessageStatusType_INCOMING_COMPLETE)
	c := gmMessage("c", now.Add(-time.Minute), gmproto.MessageStatusType_INCOMING_COMPLETE)
	old := gmMessage("old", now.Add(-2*time.Hour), gmproto.MessageStatusType_INCOMING_COMPLETE)
	deleted := gmMessage("del", now.Add(-time.Minute), gmproto.MessageStatusType_MESSAGE_DELETED)
	tombstone := gmMessage("t", now.Add(-time.Minute), gmproto.MessageStatusType_TOMBSTONE_PROTOCOL_SWITCH_TO_TEXT)
	bridged := map[string]bool{"b": true}
	isBridged := func(id string) bool { return bridged[id] }

	// Newest first, as Google Messages returns them
	missing := findMissingMessages(
		[]*gmproto.Message{c, tombstone, deleted, b, a, old},
		isBridged, time.UnixMicro(b.Timestamp), now.Add(-missedRecoveryWindow),
	)
	require.Len(t, missing, 2)
	assert.Equal(t, "a", missing[0].msg.MessageID, "oldest first")
	assert.True(t, missing[0].late, "older than the newest bridged message")
	assert.Equal(t, "c", missing[1].msg.MessageID)
	assert.False(t, missing[1].late)

	bridged["a"], bridged["c"] = true, true
	assert.Empty(t, findMissingMessages([]*gmproto.Message{c, b, a}, isBridged, time.UnixMicro(c.Timestamp), now.Add(-time.Hour)))

	// An empty room: nothing is late
	missing = findMissingMessages([]*gmproto.Message{a}, func(string) bool { return false }, time.Time{}, now.Add(-time.Hour))
	require.Len(t, missing, 1)
	assert.False(t, missing[0].late)
}

func TestAnnotateDelayed(t *testing.T) {
	ts := time.Date(2026, 11, 30, 14, 3, 5, 0, time.Local)
	text := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "hi", Format: event.FormatHTML, FormattedBody: "<b>hi</b>"},
	}}}
	annotateDelayed(text, ts)
	content := text.Parts[0].Content
	assert.Contains(t, content.Body, "hi\n\n(delayed, originally sent at 2026-11-30 14:03:05")
	assert.Contains(t, content.FormattedBody, "<b>hi</b><br><br><em>(delayed, originally sent at 2026-11-30 14:03:05")
	assert.Equal(t, map[string]any{"original_ts": ts.UnixMilli()}, text.Parts[0].Extra["fi.mau.gmessages.delayed"])

	image := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{
		{DontBridge: true, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "skipped"}},
		{Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "photo.jpg"}},
	}}
	annotateDelayed(image, ts)
	assert.Equal(t, "skipped", image.Parts[0].Content.Body)
	assert.Equal(t, "photo.jpg", image.Parts[1].Content.FileName)
	assert.Contains(t, image.Parts[1].Content.Body, "(delayed, originally sent at")

	annotateDelayed(nil, ts)
}

// A recovered message whose live event was pushed after the recovery queued it isn't labelled as
// delayed, nor one with no newer bridged message by the time it's sent.
func TestKeepDelayedNote(t *testing.T) {
	ts := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	assert.True(t, keepDelayedNote(false, ts, ts.Add(time.Second)))
	assert.False(t, keepDelayedNote(true, ts, ts.Add(time.Second)), "pushed live meanwhile")
	assert.False(t, keepDelayedNote(false, ts, ts), "nothing newer")
	assert.False(t, keepDelayedNote(false, ts, time.Time{}), "nothing bridged")
}
