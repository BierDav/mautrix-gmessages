# SIMs, conversation events and the phone agent

Fork patches `multi-sim`, `tombstone-notices` and `phone-agent` (see
`.fork-kit.toml`).

## SIMs

The bridge lists the phone's SIMs from Google Messages' settings
(`SIMCard`), labelled with the carrier name, or with the display name from the
phone agent when it runs.

- **Which SIM a room sends from:** the room's own choice (`sim` command), else
  the SIM the phone uses for the conversation (`defaultOutgoingID`), else the
  default SMS SIM (the phone agent's `default_sms_sub`, else the first active
  SIM). Reactions and typing use the same SIM.
- **Fallback:** when the room's SIM isn't in the phone's SIM list any more, or
  is inactive (Google reports `int1 == -1` or no SIM payload, or the phone
  agent reports the profile disabled), the bridge sends from the fallback SIM
  and posts an `m.notice` saying which SIM it used and why. It says so again
  when the room's own SIM is back. A notice counts as given only once it was
  sent, so a room without a Matrix room yet, or a failed send, gets it later.
- **SIMs without payload:** a SIM Google lists without a SIM payload can't
  be chosen, except when Google lists exactly one usable SIM and no payload
  for any (single-SIM phones): then the bridge sends from it without a
  payload, as upstream does.
- **No usable SIM:** when no SIM can be used (none is active, or the phone
  agent's report can't be matched to Google's SIMs, see below), messages and
  reactions fail with a message status saying why, instead of going out
  without a SIM payload.
- **Matching the phone agent's SIMs:** each subscription matches at most one
  of Google's SIMs, by number, else by carrier or display name where that's
  unambiguous: the exact name (ignoring case) first, then a name that agrees
  up to a suffix ("spusu" and "spusu mobile") if it's the only candidate on
  both sides. Google's SIMs that share a carrier and have no number can't be
  told apart: they keep Google's own active state, and if the phone reports
  fewer of that carrier's profiles active than Google lists, they're
  *uncertain*. A room still sends from its own uncertain SIM (with a notice
  saying the bridge can't verify it), but the fallback never picks an
  uncertain SIM. When the phone's default SMS SIM can't be matched, the
  fallback is the one active Google SIM left unmatched, if exactly one is (and
  it isn't uncertain) and the default is the only active subscription left
  unmatched. Otherwise it doesn't guess: sending fails until a SIM is chosen
  with `sim`.
- **SIM list changes** (a settings event from Google, or `sims` from the phone
  agent) update every room. Rooms whose conversation SIM is gone are
  refetched from the phone (one per second), so the room follows the SIM the
  phone moved the conversation to. Changes arriving during a refresh run it
  again; disconnecting or logging out stops it, and a change arriving after
  reconnecting while the stopped refresh is still finishing starts a new one.
  The refresh waits at most 10 seconds for each room's update, so one busy
  room doesn't hold up the others.
- **Display:** the room topic shows `SIM: <label> (<number>)` (option
  `sim_in_topic`), and the `m.bridge` state event has the SIM as its `network`
  section (`{"id": "sim-<participant ID>", "displayname": "SIM: …"}`).
- **Per message:** events carry `fi.mau.gmessages.protocol` (`sms`, `mms` or
  `rcs`, from Google's message type) and `fi.mau.gmessages.sim`
  (`participant_id`, `label`, `number`, `source`). Google names the SIM of
  outgoing messages only; incoming ones get the conversation's SIM
  (`"source": "conversation"`).

### Commands

- `!gm sim`: list the SIMs, and in a room, the SIM it sends from and why.
- `!gm sim <n|name|number>`: send from that SIM in this room. The change is
  applied before the bridge replies, so the next message uses it.
- `!gm sim auto`: follow the phone's SIM for the conversation again.
- `!gm start-chat <number> sim:<n|name>`: start a chat that sends from that
  SIM (also through the provisioning API's identifier).

**Limitation:** Google's `GetOrCreateConversation` request has no SIM field,
and no request is known that changes a conversation's SIM. A new chat is
created on the phone's default SIM; the bridge then sends every message of
that room with the chosen SIM's participant ID and SIM payload, as Messages
for web does when you pick a SIM in the composer. The phone's own default for
the conversation may stay on the other SIM.

### Threads per SIM

Upstream keys DM deduplication by the other party's number only. If the phone
keeps one thread per SIM for a contact, the bridge would merge them. This
hasn't been seen on a real phone: Android's SMS threads are per recipient, and
the one observed cancellation involved two threads on the same SIM. The option
`split_dms_by_sim` (default off) keys DMs by number and conversation SIM.

With it, a conversation moving to another SIM never re-IDs, merges or
tombstones a room. Its row is re-keyed to the new SIM; when another
conversation with the number already has that key, both keep their rows and
rooms, and the moved one's key gets its portal ID appended
(`<number>|sim:<id>|conv:<portal>`), so no row keeps the key of a SIM its
conversation has left. A new conversation whose key belongs to a conversation
that has since moved to another SIM gets no row instead of taking over that
conversation's room. Whether a conversation has moved is decided from its
conversation info if it's cached, else from the SIM saved in its portal
(`outgoing_id`), so it holds after a restart, before the list sync has
reached the conversation. A conversation that moved while the bridge wasn't
running has neither yet: until it's synced, it looks like it's still on its
earlier SIM.

## Conversation events (tombstones)

All `MessageStatusType` tombstones (200–279) are bridged as `m.notice` with
`fi.mau.gmessages.tombstone` set to the status name. The phone's text is used
when it sends one, else the bridge's own (`tombstone.go`), e.g. "Now texting
via SMS/MMS", "Now chatting via RCS", "Messages are now end-to-end encrypted",
"Alice left the conversation". Most are sent by the bridge bot; the ones about
something a participant did (missed video call, theme change) by their ghost.
Joins and leaves stay with the bot so the ghost isn't joined to the room again.

`bridge_tombstones`: `all` (default), `protocol` (SMS/MMS/RCS/encryption
switches and SIM changes) or `none`. Upstream dropped protocol switches in DMs
and several tombstones everywhere.

`RBM_SIM_SWITCH` and `ACTIVE_SELF_IDENTITY_CHANGED` also make the bridge
refetch the conversation to update the room's SIM.

## Phone agent

Optional (`phone_agent.enabled`); inert when disabled. The contract is
`docs/gmessages-bridge.md` in the Prism repository.

- **Reads** the `read_topic` JSON stream from ntfy (`since=25h` on start,
  then the last message ID), reconnecting with backoff. A stream that stays
  silent for 2 minutes (ntfy sends a keepalive every 45 s) is reconnected. Messages with another
  `v` or `phone`, or of an unknown type, are ignored. The newest `sims` and
  `health` are the current state.
- **`sims`** label the SIMs, mark disabled profiles inactive and give the
  default SMS SIM. Google's SIMs are matched by number, else by carrier.
- **`sms`**: every SMS/MMS row no older than 30 minutes (and not from before
  the bridge started) waits for a message from Google Messages, live or
  backfilled, with the same direction and kind (SMS or MMS; RCS never
  matches), the same SIM where both sides know it (Google names the SIM of
  outgoing messages only), a timestamp within two minutes and the same
  participants (`h(number)` of the conversation's other participants). Events
  are keyed by row (`kind`, `at`, `addrs`): a further event for a pending row
  replaces it, and one for a row already matched or reported is ignored.
  Without a match after two minutes, the bridge fetches the matching
  conversation's 25 newest messages and bridges every one from the last 32
  minutes that isn't bridged yet (by message ID), even if it's older than the
  newest bridged message. Matrix rooms can't take messages in the middle of
  their history, so such a message is sent as a new one with a note
  "(delayed, originally sent at …)" and `fi.mau.gmessages.delayed`. Messages
  Google Messages pushed live meanwhile are left to the live event, and the
  note is checked again right before sending: a message whose live event
  arrived after the recovery queued it, or with no newer bridged message by
  then, goes out without it. A conversation without a room is resynced with
  backfill instead. A message sent from Matrix whose echo from Google Messages
  hadn't arrived before the bridge restarted is bridged a second time by the
  recovery (or by backfill), as upstream does: the bridge doesn't know the
  message ID it got on the phone, as the pending send that matches the echo to
  the Matrix event is only kept in memory. The phone's
  `sms` stream is not complete (Android hides restricted rows such as one-time
  codes from Prism), so only an unmatched `sms` triggers this, never a missing
  one. A matched incoming SMS that arrived on another SIM than the room sends
  from gets a notice with the `sim` command to switch.
- **`health`** warnings (not Doze-exempt, standby bucket above 20, not the SMS
  app, not running, shell down) are logged and shown in the bridge state as
  `info.phone_agent.health_warnings`.
- **Writes** `state` to `write_topic` whenever the first login's sent bridge
  state maps to another phone state (`connected`, `phone-not-responding`,
  `unpaired`, `other-browser`, `error`), and a `ping` on start and hourly.

Numbers are hashed as the first 16 hex digits of SHA-256 over the E.164 form,
normalized like the phone's `GmNumbers.e164`: only digits, whitespace and
`+ - ( ) . /` are allowed; `+` or `00` followed by 8 to 15 digits not starting
with 0 gives `+digits`; 6 digits or fewer are short codes; a national number
with a trunk 0 gets `default_country_code` in place of the 0. Everything else
is hashed as given, lower-cased, without whitespace (`BANK-ALERT` →
`bank-alert`). The phone tries libphonenumber before the trunk-0 rule, which
the bridge doesn't have: national numbers without a trunk 0 (and Italian
numbers, which keep their 0) can hash differently.
