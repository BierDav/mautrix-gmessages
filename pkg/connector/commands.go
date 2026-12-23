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
	"strings"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

var cmdSIM = &commands.FullHandler{
	Func: fnSIM,
	Name: "sim",
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionChats,
		Description: "List the phone's SIMs, or choose the SIM this room sends from (`auto` follows the phone again). Start a chat on a SIM with `start-chat <number> sim:<n>`.",
		Args:        "[_number or name_ | `auto`]",
	},
	RequiresLogin: true,
}

func (gc *GMConnector) registerCommands() {
	proc, ok := gc.br.Commands.(*commands.Processor)
	if !ok {
		gc.br.Log.Warn().Type("processor_type", gc.br.Commands).Msg("Unknown command processor, not registering commands")
		return
	}
	proc.AddHandlers(cmdSIM, cmdSetActive)
}

func commandClient(ce *commands.Event) *GMClient {
	var login *bridgev2.UserLogin
	if ce.Portal != nil && ce.Portal.Receiver != "" {
		login = ce.Bridge.GetCachedUserLoginByID(ce.Portal.Receiver)
		if login != nil && login.UserMXID != ce.User.MXID && !ce.User.Permissions.Admin {
			login = nil
		}
	}
	if login == nil {
		login = ce.User.GetDefaultLogin()
	}
	if login == nil {
		return nil
	}
	gc, _ := login.Client.(*GMClient)
	return gc
}

func fnSIM(ce *commands.Event) {
	gc := commandClient(ce)
	if gc == nil {
		ce.Reply("You're not logged in.")
		return
	}
	list := gc.simList()
	var meta *PortalMetadata
	var state portalSIMState
	var current simSelection
	if ce.Portal != nil {
		if portalMeta, ok := ce.Portal.Metadata.(*PortalMetadata); ok && ce.Portal.Receiver == gc.UserLogin.ID {
			meta = portalMeta
			state = gc.portalSIMState(meta)
			current = gc.selectStateSIM(state)
		}
	}
	if len(ce.Args) == 0 {
		reply := formatSIMList(list, current.SIM)
		if meta != nil {
			reply += "\n\n" + describeRoomSIM(state, current)
			reply += "\n\nUse `$cmdprefix sim <number>` to send from another SIM in this room, or `$cmdprefix sim auto` to follow the phone."
		}
		ce.Reply(reply)
		return
	} else if meta == nil {
		ce.Reply("Use `$cmdprefix sim <number>` in a chat room to choose its SIM.")
		return
	}
	arg := strings.Join(ce.Args, " ")
	var setOverride func(meta *PortalMetadata) bool
	var reply string
	switch strings.ToLower(arg) {
	case "auto", "default", "reset", "clear":
		setOverride = func(meta *PortalMetadata) bool {
			changed := meta.SIMOverride != "" || meta.SIMOverrideNumber != ""
			meta.SIMOverride, meta.SIMOverrideNumber = "", ""
			return changed
		}
		reply = "This room now sends from the SIM the phone uses for the conversation."
	default:
		entry, err := parseSIMChoice(list, arg)
		if err != nil {
			ce.Reply(capitalize(err.Error()) + ".\n\n" + formatSIMList(list, current.SIM))
			return
		} else if !entry.Active {
			ce.Reply(fmt.Sprintf("SIM %d (%s) is not active on the phone.", entry.Index, entry.Describe()))
			return
		}
		setOverride = func(meta *PortalMetadata) bool {
			changed := meta.SIMOverride != entry.ParticipantID || meta.SIMOverrideNumber != entry.Number
			meta.SIMOverride, meta.SIMOverrideNumber = entry.ParticipantID, entry.Number
			return changed
		}
		reply = fmt.Sprintf("This room now sends from SIM %d, %s.", entry.Index, entry.Describe())
	}
	// Apply the change before replying, so that a message sent right after the reply already
	// uses the new SIM
	if err := gc.applySIMUpdate(ce.Ctx, ce.Portal, setOverride); err != nil {
		ce.Log.Err(err).Msg("Failed to change room SIM")
		ce.Reply("Failed to change this room's SIM: %v", err)
		return
	}
	ce.Reply(reply)
}

func describeRoomSIM(state portalSIMState, sel simSelection) string {
	if sel.SIM == nil {
		if sel.NoSIM {
			return sel.SendError()
		}
		return "Google Messages hasn't reported which SIM this room uses yet."
	}
	desc := fmt.Sprintf("This room sends from SIM %d, %s (%s).", sel.SIM.Index, sel.SIM.Describe(), sel.Source)
	if notice := sel.Notice(); notice != "" {
		desc += " " + notice
	} else if state.Override == "" {
		desc += " It follows the SIM the phone uses for the conversation."
	}
	return desc
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

var cmdSetActive = &commands.FullHandler{
	Func: fnSetActive,
	Name: "set-active",
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionAuth,
		Description: "Make the bridge the active Google Messages web session again, e.g. after Messages was opened in another browser.",
		Args:        "[_login ID_]",
	},
	RequiresLogin: true,
	NetworkAPI:    commands.NetworkAPIImplements[*GMClient],
}

func fnSetActive(ce *commands.Event) {
	login := ce.User.GetDefaultLogin()
	if len(ce.Args) > 0 {
		login = ce.Bridge.GetCachedUserLoginByID(networkid.UserLoginID(strings.TrimSpace(ce.Args[0])))
		if login == nil || login.UserMXID != ce.User.MXID {
			ce.Reply("Login `%s` not found", ce.Args[0])
			return
		}
	}
	gc, ok := login.Client.(*GMClient)
	if !ok || gc.Client == nil {
		ce.Reply("You're not logged in to Google Messages")
		return
	}
	ctx := ce.Log.WithContext(ce.Ctx)
	if !gc.Client.IsConnected() {
		if !gc.IsLoggedIn() {
			ce.Reply("You're not logged in to Google Messages, log in again to reconnect")
			return
		}
		// Connecting sets the session active once the connection is up.
		gc.Disconnect()
		gc.Connect(context.WithoutCancel(ctx))
		ce.Reply("Reconnecting to Google Messages and making the bridge the active session")
		return
	}
	if err := gc.Client.SetActiveSession(ctx); err != nil {
		ce.Reply("Failed to make the bridge the active session: %v", err)
		return
	}
	ce.Reply("Asked Google Messages to make the bridge the active session again")
}
