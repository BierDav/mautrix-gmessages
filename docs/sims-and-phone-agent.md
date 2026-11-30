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
  is inactive (Google reports `int1 == -1`, or the phone agent reports the
  profile disabled), the bridge sends from the fallback SIM and posts an
  `m.notice` saying which SIM it used and why. It says so again when the
  room's own SIM is back.
- **SIM list changes** (a settings event from Google, or `sims` from the phone
  agent) update every room. Rooms whose conversation SIM is gone are
  refetched from the phone, so the room follows the SIM the phone moved the
  conversation to.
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
- `!gm sim <n|name|number>`: send from that SIM in this room.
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
  then the last message ID), reconnecting with backoff. Messages with another
  `v` or `phone`, or of an unknown type, are ignored. The newest `sims` and
  `health` are the current state.
- **`sims`** label the SIMs, mark disabled profiles inactive and give the
  default SMS SIM. Google's SIMs are matched by number, else by carrier.
- **`sms`**: every SMS/MMS row no older than 30 minutes (and not from before
  the bridge started) waits for a message from Google Messages, live or
  backfilled, with the same direction, a timestamp within two minutes and the
  same participants (`h(number)` of the conversation's other participants). Without one after two minutes, the bridge fetches the
  matching conversation and resyncs it with backfill. A matched incoming SMS
  that arrived on another SIM than the room sends from gets a notice with the
  `sim` command to switch.
- **`health`** warnings (not Doze-exempt, standby bucket above 20, not the SMS
  app, not running, shell down) are logged and shown in the bridge state as
  `info.phone_agent.health_warnings`.
- **Writes** `state` to `write_topic` whenever the first login's sent bridge
  state maps to another phone state (`connected`, `phone-not-responding`,
  `unpaired`, `other-browser`, `error`), and a `ping` on start and hourly.

Numbers are hashed as the first 16 hex digits of SHA-256 over the E.164 form.
The bridge normalizes `+…` and `00…`, and national `0…` numbers with
`default_country_code`. Everything else is hashed as given, lower-cased,
without whitespace.
