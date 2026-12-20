# Connect on demand for a one-device tank — design

Fork: `sambrix-labs/ha-mobius` (from r3pek/ha-mobius v0.13.0, caa77f0; upstream's home is code.r3pek.org, GitHub is
its mirror). Owner: Godwin. Status: for approval, 2026-12-20 (builder check done; answers folded in, marked *my call*).

## Why

Godwin's return pump is an AquaIllumination **Axis 90** (serial `A27B0010A2RBB4`, the only Mobius device in its tank).
His Reef Portal (reef.godwin.pro, repo `reefops`) stops and restarts it through Home Assistant by writing the pump's
whole schedule (`mobius.write_schedule_group`) during Apex feeds, Apex maintenance and his Pause.

Since 2026-12-18 the pump's Bluetooth **hangs every 0.5–2.5 h**: it stops advertising entirely and stays gone until its
power is cut. Proven on 2026-12-19 23:00 with a phone scan (nRF Connect): while HA said "not advertising", the phone did
not see the pump either; 20 s after a power cycle it advertised again (manufacturer data `00D0 29 "A27B0010A2RBB4"`).
HA's adapter is fine (other devices keep working). It still dropped with HA's polling turned off (2026-12-20 01:13).

The integration holds a **permanent** connection to this pump: a mesh device is made its tank's *gateway*, and nothing
closes the gateway connection except a failed operation (`coordinator.py` `MobiusConnectionManager`; disconnects only in
`mark_disconnected()` after a failed poll, `disconnect()` on unload / promotion). The myAI app, with which the pump never
hung, connects only while its screen is open. The 24/7 link is the most likely trigger, so: **connect to act, then let
go.**

## Goals

1. For a tank with **exactly one device**, no connection is held between operations: every operation connects, does its
   work, and the link is closed after **10 s** without use.
2. Every operation that exists today still works: schedule write / read, the read after a write, entity actions (buttons,
   switches, selects, numbers), the clock sync.
3. **An hourly check**: one short connection that reads the pump (the integration's normal full poll) and, through the
   existing clock check, corrects the pump's clock when it is off by more than 60 s. This is both the "is it still
   alive?" check and the clock keeper — no separate daily sync.
4. **Plain logging** at INFO, no debug mode needed: one line per connect (what for, how long it took), per disconnect
   (why, how long the link was held), per hourly check (result, speed, clock offset), per clock correction, per failure
   (with the hint to power-cycle when the pump is not advertising).
5. A failed hourly check makes the entities unavailable as today (after the existing 5-min grace), so the portal's
   `pump_unreachable` keeps working.

## Non-goals

- Multi-device tanks: their behaviour (held gateway, relaying, failover) stays exactly as upstream.
- Deleting unused features (lights, scenes, relaying, firmware check, mesh peer lists). They stay in the code; for a
  one-device tank the ones that would touch the pump on their own are switched off (below). Keeping the diff small keeps
  upstream fixes easy to bring over.
- Changing the portal's logic (it keeps reading the speed sensor each minute and writing the schedule); only its env
  (device id) changes at install, if HA gives the device a new id.
- Making the pump's Bluetooth stack itself more robust: out of our reach.

## Anti-goals (a failure even if it "works")

- Any timer that reconnects to the pump more often than the hourly check while nothing is asked of it.
- An idle close that cuts a schedule write mid-way (a half-written schedule on the pump).
- An intentional close counted as "the pump vanished" (gateway promoted away, entities flipping unavailable, alerts).
- Clock writes repeating on stale data.

## Approaches considered

- **A. Idle timer in the connection manager — chosen (Godwin, 2026-12-20).** Every operation already goes through
  `MobiusConnectionManager.ensure_connected()` / `async_get_connected_device()`. Add an idle close there; make an
  intentional close not count as loss; keep the per-minute tank check off the pump. Small, contained, testable with the
  existing mocks. Cost: features that need 2+ devices do nothing for this tank (no loss — there is one device).
- B. Route the Axis through the existing Bluetooth-only path (`_fetch_direct`: connect, poll, disconnect). Gives
  on-demand reads, but actions still leave the link open, so it needs A's idle timer anyway: more change, no gain.
- C. No fork changes; the portal disables/enables the whole HA config entry around each action. Each action = a full
  integration start-up (10–30 s, several connections), entities unavailable most of the time. Rejected.

## The design

### 1. When it applies

On-demand mode is on for a tank whose config entry has exactly one device (`len(entry.data[CONF_DEVICES]) == 1`), and
off otherwise. No user option (*builder's call to revisit only if a second device is ever added*).

### 2. Idle close (the core)

In `MobiusConnectionManager` (coordinator.py), on-demand mode only:

- Every use marks activity: `ensure_connected()` and anything that hands the cached device to a caller
  (`async_get_connected_device()` → services, entity actions, `async_tank_broadcast`, the coordinator's fetch).
- An operation in flight holds the link: the close never happens while one is running. *Builder decides the mechanism*
  — a usage counter / async context manager around each operation, or waiting on python-mobius's I/O lock — but the
  guarantee is: **no close while an exchange is in progress**; a multi-fragment schedule write always completes.
- After the last operation ends, a single timer closes the link when it has been idle for `IDLE_DISCONNECT_AFTER = 10 s`
  (const.py). New activity cancels/re-arms it. The 10 s lets a write and its follow-up refresh share one connection.
- An **intentional** close does not set `_lost_since` and is not seen by the gateway registry as a lost gateway: no
  promotion, no "disconnected and not advertising" warning, no election churn. Only a *failed* connect/operation counts
  as loss, as today.
- Unload/reload still disconnects immediately, as today.

### 3. Nothing touches the pump on its own except the hourly check

- **Coordinator poll interval**: in on-demand mode the coordinator's `update_interval` is **1 h** (the hourly check). The
  poll-interval number entity's maximum rises to 3600 s so it can show/adjust it; in on-demand mode its default is
  3600 s. HA's "Enable polling for updates" must be **on** for the hourly check to run (it is off since 2026-12-19
  23:07; turned back on at install).
- **Tank check** (`TANK_REVALIDATION_INTERVAL` 1 min, `__init__.py` ~234–311): already never reconnects; in on-demand
  mode it also must not use an open link for the mesh peer read (the 5-min `discover_mesh_peers_auto`) and must not keep
  it open — skip the mesh read for a one-device tank. Its "no gateway → re-elect" path must treat an idle-closed gateway
  as fine, not missing.
- **Advertisement callback, firmware check (cloud HTTP), scene recheck**: unchanged (they either don't use BLE or only
  follow a user action).

### 4. Reads, freshness and availability

- After a write the integration already requests a refresh (`services.py` `_after_write`, entity actions) — a full poll
  on the same connection; the portal's "did it really stop?" check reads that. Unchanged.
- The refresh after a write already shows the new speed: live on 2026-12-19 the speed sensor changed in the same
  second as the write (pause 07:51:09 → 0.0 at 07:51:09; resume 07:51:22 → 60.0 at 07:51:22). So no second refresh is
  added (*my call; if the live test shows a lag, add one refresh ~90 s after a write*). A speed change made outside the
  portal (myAI) is seen only at the next check — accepted: myAI is deleted.
- `read_schedule_group` keeps its 60-s cache; otherwise it connects on demand.
- Between checks the entities show the last good reading and stay available (as with polling off today). A failed
  hourly check (or failed refresh after a write) follows the existing grace logic: unavailable once the last success is
  older than `MARK_UNAVAILABLE_AFTER` (5 min) — i.e. on the first failure, since the previous success is ~1 h old.

- **Back after a failure (my call):** once a check or operation has failed, the pump's next advertisement (HA's
  Bluetooth callback — an event, not a timer) triggers **one** check, so after Godwin power-cycles the pump the entities
  and the portal's alert recover within seconds instead of waiting up to an hour. Only after a failure; never in normal
  running. *Amended (final review):* HA calls that callback only when the advertisement's payload changes, and the
  pump's never does, so the 1-min tank check also looks in HA's Bluetooth cache: an advertisement newer than the
  failure triggers the same one check (within a minute, not seconds).
- **The only gateway is never dropped (my call):** in on-demand mode a failed connect or operation marks the pump
  unreachable (entities unavailable after the grace, as above) but keeps it as the tank's gateway — no promotion away, no
  "no gateway" state — so the next portal write or check simply tries to connect again. `gateway_registry.py` changes
  only for this.
- A new hang is noticed at the next hourly check or the next write, whichever comes first (up to 1 h; today ~1 min) —
  the price of not holding the link (Godwin chose hourly, 2026-12-20).

### 5. Clock

- `_async_check_tank_time` stays a coordinator listener; it now runs after each hourly check and each post-write refresh.
- Fix: decide on **fresh** data only — skip when the drift value did not come from the refresh that just finished
  (today it can repeat a sync every 5 min on a stale drift value). After a successful clock write, the next check
  measures again; no second write on the same reading.
- Same threshold (60 s), same time-zone fix, same switch (`time_sync_enabled`).

### 6. Logging (INFO, logger `custom_components.mobius`)

Exact wording is the builder's; content is fixed:

- `Axis90 (A27B0010A2RBB4): connected for <reason> in 1.6s` — reason = the operation (write_schedule_group,
  read_schedule_group, hourly check, refresh after write, clock sync, <entity action>).
- `…: disconnected after 10s idle (held 13.8s)`.
- `…: hourly check OK — speed 60 %, clock off by +2 s`.
- `…: clock corrected (was +74 s)`.
- `…: connect FAILED for <reason>: not advertising — power-cycle the pump if this repeats` / other errors verbatim.
- Existing DEBUG lines stay DEBUG. No secrets in logs (there are none to log).

### 7. Version and install

- Version `0.13.0+sambrix.1` (manifest), tag `v0.13.0-sambrix.1`; `codeowners`/`documentation`/`issue_tracker` point to
  the fork. README gets a short "Sambrix fork" section: what changed and why.
- Install (each step with Godwin's OK, not before a feed): remove the current Mobius entry and the r3pek HACS repo → add
  `sambrix-labs/ha-mobius` as a HACS custom repository → install → restart HA → add the pump (discovery) → turn polling
  on in the entry's System options → update the portal's env (`HA_PUMP_DEVICE`, speed sensor) if the ids changed →
  watch.

## Constraints

- python-mobius 0.13.0 has no idle/keepalive support; the change lives in the integration.
- Existing tests (≈349, pytest + pytest-homeassistant, mocked `MobiusDevice`) must keep passing; new behaviour gets tests
  in the same style (`tests/test_coordinator.py` patterns: `_make_registry`, `_mark_gateway_connected`).
- Multi-device behaviour must be byte-for-byte the upstream path (tests for it unchanged).

## Success

- Live: 72 h with no "not advertising" (today: every 0.5–2.5 h); HA log shows short connects (≈ 1/h plus one per portal
  action / renewal) and every disconnect after ~10 s idle.
- Portal: Pause/Resume, speed, an Apex feed and Cntl_A1 all work and are verified; clock offset reported each hour stays
  under 60 s or is corrected.

## Left to the builder

The in-flight guard mechanism; where exactly the on-demand flag lives (connection manager vs runtime data); exact log
wording; how to test the idle timer deterministically (fake clock / short timeout); whether the hourly interval reuses
`update_interval` directly or a separate timer (either is fine if polling-off still stops it and the number entity
shows it).
