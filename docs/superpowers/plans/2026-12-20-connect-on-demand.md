# Connect on demand for a one-device tank — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** For a tank with exactly one device, open the Bluetooth link only to do something, close it after 10 s
without use, check the pump once an hour, and leave every multi-device tank exactly as upstream.

**Architecture:** `MobiusConnectionManager` gains an in-use counter (`hold(reason)`) and an idle timer that closes the
link 10 s after the last holder leaves; that close is not counted as a loss. Every operation (poll, service, entity
action, websocket read, tank broadcast, clock sync) runs inside a hold. An `on_demand` flag, true only when the config
entry has one device, switches this on; it also sets the coordinator interval to 1 h, keeps the tank check off the
pump, keeps the only gateway, and arms one check on the next advertisement after a failure.

**Tech Stack:** Python 3.14, Home Assistant custom integration, python-mobius 0.13.0, pytest +
pytest-homeassistant (`hass`, `freezer`, `async_fire_time_changed`), mocked `MobiusDevice`.

**Spec:** `docs/superpowers/specs/2026-12-20-connect-on-demand-design.md` (approved, binding). Read it before your task.

## Global Constraints

- Repo `/home/godwin/workspace/reefops/ha-mobius`, branch `feat/connect-on-demand`. Commit after each task; stage only
  the files you changed (`git add <paths>`), never `git commit -a`. Every commit message ends with:
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` and
  `Claude-Session: https://claude.ai/code/session_01CEV5dpnaUaATTASq6tJ9cp`.
- Test environment (already created; `.venv/` is in `.git/info/exclude`, never in `.gitignore`). To rebuild:
  `uv venv --python 3.14 .venv && uv pip install --python .venv/bin/python "pytest-homeassistant[bluetooth]" -r requirements_test.txt "python-mobius~=0.13.0" "bleak-retry-connector>=3.0"`
  (HA 2026.12.3, pytest-homeassistant 2026.12.3, python-mobius 0.13.0 from PyPI). No sudo, nothing system-wide.
- Run one file: `.venv/bin/python -m pytest tests/test_on_demand.py -q -p no:cacheprovider` (from the repo root).
  Full suite: `.venv/bin/python -m pytest tests/ -q -p no:cacheprovider > <your scratchpad>/suite.log 2>&1; tail -3 <your scratchpad>/suite.log` — never read the whole log back.
- **Baseline (2026-12-20, before any change): 545 passed, 1 failed** —
  `tests/test_update.py::test_newer_driver_firmware_is_shown_as_an_update` (`AttributeError: 'dict' object has no
  attribute 'startswith'`: HA 2026.12's release notes are a dict). Pre-existing, not ours; leave it. "Suite green" in
  this plan means: only that one failure.
- On-demand mode ⇔ `len(entry.data[CONF_DEVICES]) == 1`. No user option.
- Values (spec): `IDLE_DISCONNECT_AFTER = timedelta(seconds=10)`; `ON_DEMAND_POLL_INTERVAL = timedelta(hours=1)`;
  poll-interval number on-demand: default 3600, max 3600 (held mode keeps 30 / 300); unchanged:
  `MARK_UNAVAILABLE_AFTER` 5 min, `CLOCK_DRIFT_THRESHOLD` 60 s, `TIME_SYNC_COOLDOWN` 5 min, `POLL_INTERVAL` 30 s.
- Multi-device (held) behaviour stays byte-for-byte upstream: every new branch is gated on `on_demand`; new logging,
  timers and flags do nothing in held mode. No existing multi-device test is edited.
- An existing one-device test that goes through the real `async_setup_entry` and breaks because it now runs on demand
  may only gain `@pytest.mark.held_connection` (Task 2's marker); its body and assertions are never edited. Each task
  names the tests it expects to need it; mark any other one only if it is the same kind (one-device full setup testing
  upstream held behaviour) and say so in your report.
- All new tests go in `tests/test_on_demand.py`, in the style of `tests/test_coordinator.py` (`_make_registry`,
  `_make_fake_pump_device`, `PUMP_SERIAL`, `PAN_ID` imported from `tests.test_coordinator`).
- Timers only through HA helpers: `async_call_later` with `HassJob(..., cancel_on_shutdown=True)` (otherwise the
  harness fails tests with "Lingering timer"). Tests move time with the `freezer` fixture +
  `async_fire_time_changed(hass)` (from `tests.common`) + `await hass.async_block_till_done()`; no real sleeps.
- Log content per spec §6 at INFO (failures at WARNING), logger `custom_components.mobius`, ASCII `--` like the
  existing lines. Devices are named by serial. Existing DEBUG lines stay DEBUG.
- No new dependencies. Keep upstream structure; smallest diff that does the job.

## Review Focus

- A write that starts while an idle close is mid-disconnect must wait for it and reconnect, never use the closing
  device — Task 1 `test_operation_during_idle_close_waits_and_reconnects`.
- Overlapping operations (portal write + HA entity action + hourly check) close the link only after the last one ends,
  and a write plus its follow-up refresh share one connection — Task 1 `test_overlapping_operations_close_after_the_last`,
  Task 3 `test_write_and_its_refresh_share_one_connection`.
- A pump that advertises but still can't be reached must not turn advertisements into a reconnect loop: the check
  after an advertisement, if it fails, does not arm another — Task 4 `test_failed_recovery_check_does_not_rearm`.
- Unload, reload or HA shutdown with the idle timer armed: no close after unload, no lingering timer — Task 1
  `test_unload_disconnect_cancels_the_idle_timer` (+ `cancel_on_shutdown=True`).
- A clock reading that arrived during the sync cooldown is never acted on later — Task 5
  `test_reading_from_the_cooldown_is_not_used_later`.

---

### Task 1: Idle close in the connection manager

**Files:**
- Modify: `custom_components/mobius/const.py` (new constants near `GATEWAY_GONE_AFTER`)
- Modify: `custom_components/mobius/coordinator.py:211-230` (exceptions), `:409-548` (`MobiusConnectionManager`)
- Create: `tests/test_on_demand.py`

**Interfaces:**
- Consumes: nothing new.
- Produces:
  - `const.IDLE_DISCONNECT_AFTER = timedelta(seconds=10)`; `const.RECOVERY_CHECK_REASON = "check after advertisement"`.
  - `coordinator.ConnectFailed(UpdateFailed)` — raised by `ensure_connected()` where it raised
    `UpdateFailed(f"Error connecting to …")` (same message, still an `UpdateFailed`).
  - `MobiusConnectionManager(hass, serial, semaphore, on_demand: bool = False)`; attribute `on_demand: bool`.
  - `MobiusConnectionManager.hold(reason: str)` — `@contextlib.asynccontextmanager`, yields `None`; does not connect.
  - `MobiusConnectionManager.recheck_wanted: bool` (initially `False`).
  - Test helpers in `tests/test_on_demand.py` (later tasks reuse them): `_fake_link_device(device=None) -> MagicMock`,
    `_patched_link(manager, make_device=MagicMock)` (context manager, yields the list of fake devices created),
    `_advance(hass, freezer, seconds)`.

- [ ] **Step 1: Write the failing tests** in `tests/test_on_demand.py`.

Helpers: `_fake_link_device(device=None)` gives `device` (default a new `MagicMock()`) `is_connected = True`,
`connect = AsyncMock()` and `disconnect = AsyncMock(side_effect=...)` that sets its `is_connected` to `False`.
`_patched_link(manager, make_device=MagicMock)` patches `custom_components.mobius.coordinator.MobiusDevice`
(side_effect: `_fake_link_device(make_device())` per call, appended to the yielded list; pass
`make_device=_make_fake_pump_device` for devices that answer a poll) and `manager._resolve_current_ble_device` (`AsyncMock(return_value=MagicMock())`).
`_advance(hass, freezer, s)`: `freezer.tick(s); async_fire_time_changed(hass); await hass.async_block_till_done()`.
`manager = MobiusConnectionManager(hass, PUMP_SERIAL, asyncio.Semaphore(2), on_demand=True)` unless stated.

```python
async def test_idle_link_closes_after_10_s(hass, freezer, caplog):
    # async with manager.hold("hourly check"): await manager.ensure_connected()
    await _advance(hass, freezer, 9);  devices[0].disconnect.assert_not_awaited()
    await _advance(hass, freezer, 2);  devices[0].disconnect.assert_awaited_once()
    assert manager.is_connected is False
    assert "disconnected after 10s idle (held" in caplog.text           # INFO

async def test_intentional_close_is_not_a_loss(hass, freezer):
    # same steps as the test above, then:
    assert manager._lost_since is None and manager.lost_for() == 0.0

async def test_no_close_while_an_operation_is_in_flight(hass, freezer):
    # inside one hold: connect, then _advance 60 s -> disconnect not awaited
    # leave the hold, _advance 11 s -> disconnect awaited once

async def test_overlapping_operations_close_after_the_last(hass, freezer):
    # two holds open; leave the first; _advance 11 -> not closed; leave the second; _advance 11 -> closed once

async def test_new_activity_rearms_the_timer(hass, freezer):
    # leave a hold at t; at t+8 enter and leave another hold; _advance to t+11 -> not closed; to t+19 -> closed

async def test_operation_during_idle_close_waits_and_reconnects(hass, freezer):
    # devices[0].disconnect blocks on an asyncio.Event; fire the idle timer; start
    # `async with manager.hold("write_schedule_group"): got = await manager.ensure_connected()` as a task;
    # release the event; assert got is devices[1] and len(devices) == 2

async def test_idle_close_swallows_disconnect_errors(hass, freezer):
    # devices[0].disconnect raises IOError -> no exception, manager.is_connected is False

async def test_unload_disconnect_cancels_the_idle_timer(hass, freezer):
    # leave a hold (timer armed); await manager.disconnect(); _advance 11 -> disconnect awaited exactly once

async def test_unheld_ensure_connected_still_idles(hass, freezer):
    # await manager.ensure_connected() with no hold; _advance 11 -> closed

async def test_connect_is_logged_with_its_reason(hass, caplog):
    # hold("write_schedule_group") + ensure_connected -> INFO "connected for write_schedule_group in"

async def test_not_advertising_logs_the_power_cycle_hint(hass, caplog):
    # _resolve_current_ble_device -> None; hold("hourly check") + ensure_connected raises DeviceNotAdvertising
    assert "connect FAILED for hourly check: not advertising" in caplog.text and "power-cycle" in caplog.text
    assert manager.recheck_wanted is True

async def test_connect_error_raises_connect_failed(hass, caplog):
    # MobiusDevice(...).connect raises IOError("boom") -> pytest.raises(ConnectFailed); isinstance UpdateFailed
    assert "connect FAILED for hourly check: " in caplog.text

async def test_operation_failure_is_logged_and_wants_a_recheck(hass, caplog):
    # inside hold("write_schedule_group") raise IOError("timed out") after connecting
    assert "write_schedule_group FAILED: timed out" in caplog.text and manager.recheck_wanted is True

async def test_recheck_flag_rules(hass):
    # a failure inside hold(RECOVERY_CHECK_REASON) leaves recheck_wanted False;
    # recheck_wanted True + a hold that ends without error -> False

async def test_held_mode_never_idles_or_logs(hass, freezer, caplog):
    # on_demand=False: hold + connect + leave; _advance 3600 -> disconnect not awaited;
    # no "connected for" / "disconnected after" in caplog; a failing hold leaves recheck_wanted False
```

- [ ] **Step 2: Run and see them fail**

Run: `.venv/bin/python -m pytest tests/test_on_demand.py -q -p no:cacheprovider`
Expected: FAIL (`on_demand` unexpected keyword / `hold` missing).

- [ ] **Step 3: Implement in `coordinator.py`**

- `class ConnectFailed(UpdateFailed)` next to `DeviceNotAdvertising`; `ensure_connected` raises it instead of the
  plain `UpdateFailed` for a failed connect.
- `__init__` adds `on_demand`, `_users = 0`, `_reason = "operation"`, `_idle_unsub = None`, `_connected_at = None`,
  `recheck_wanted = False`.
- `hold(reason)`: on entry cancel the idle timer, set `_reason = reason` when `_users == 0`, `_users += 1`. On exit
  (`finally`) `_users -= 1`, then `_arm_idle_close()`. On an exception, only when `on_demand`: log at WARNING —
  `DeviceNotAdvertising` → `"%s: connect FAILED for %s: not advertising -- power-cycle the pump if this repeats"`,
  `ConnectFailed` → `"%s: connect FAILED for %s: %s"`, anything else → `"%s: %s FAILED: %s"`; set
  `recheck_wanted = True` unless `reason == RECOVERY_CHECK_REASON`; re-raise. On a clean exit with `on_demand`:
  `recheck_wanted = False`.
- `_arm_idle_close()` (`@callback`): only when `on_demand and is_connected and _users == 0`; replaces any armed timer
  with `async_call_later(hass, IDLE_DISCONNECT_AFTER, HassJob(self._idle_timer_fired, f"mobius idle close of {serial}", cancel_on_shutdown=True))`.
  Every successful return of `ensure_connected()` (fast path and new connection) calls it (a no-op inside a hold).
- `_idle_timer_fired(_now)` starts `_async_idle_close()` as a background task. `_async_idle_close()`: under
  `self._lock`, return if `_users` or not `is_connected`; take the device and set `_device = None` with no `await` in
  between (so a concurrent `ensure_connected` waits on the lock and reconnects); `await device.disconnect()` with
  exceptions logged at DEBUG; INFO `"%s: disconnected after %ds idle (held %.1fs)"`. Never touches `_lost_since`.
- `ensure_connected` sets `_connected_at` on a new connection and, only when `on_demand`, logs INFO
  `"%s: connected for %s in %.1fs"` (serial, `_reason`, connect time).
- `disconnect()` cancels the idle timer first; otherwise unchanged (unload/reload still close at once).

- [ ] **Step 4: Run the file** — Expected: all pass.
- [ ] **Step 5: Full suite** — Expected: green (only the baseline failure).
- [ ] **Step 6: Commit** — `git add custom_components/mobius/const.py custom_components/mobius/coordinator.py tests/test_on_demand.py`;
  message `feat(mobius): idle close for on-demand connections`.

---

### Task 2: On-demand mode for a one-device tank

**Files:**
- Modify: `custom_components/mobius/const.py`, `custom_components/mobius/__init__.py` (`MobiusRuntimeData`,
  `_notify_single_device_tank` ~139-170, `async_setup_entry` ~438-596),
  `custom_components/mobius/gateway_registry.py` (`PanGroup` ~155, `join` ~270, `_assign_gateway` ~401),
  `custom_components/mobius/coordinator.py` (`MobiusDeviceCoordinator.__init__` ~799, `_become_bluetooth_only` ~978),
  `custom_components/mobius/number.py` (`PollIntervalNumber` ~32-60), `tests/conftest.py`, `pytest.ini`
- Test: `tests/test_on_demand.py`; marker only: `tests/test_number.py`, `tests/test_init.py`

**Interfaces:**
- Consumes: `MobiusConnectionManager(..., on_demand=)` (Task 1).
- Produces:
  - `const.ON_DEMAND_POLL_INTERVAL = timedelta(hours=1)`.
  - `__init__._is_on_demand(entry: ConfigEntry) -> bool` — `len(entry.data.get(CONF_DEVICES, [])) == 1`; the only place
    the mode is decided (`async_setup_entry` calls it once).
  - `MobiusRuntimeData.on_demand: bool = False`.
  - `PanGroup.on_demand: bool = False`; `GatewayRegistry.join(pan_id, serial, rssi=None, prefer_as_gateway=False, on_demand: bool = False)`
    sets `group.on_demand` under `group.lock` before any gateway assignment; `_assign_gateway` passes
    `on_demand=group.on_demand` to the new manager.
  - `MobiusDeviceCoordinator(hass, entry, registry, serial, pan_id, bluetooth_only=False, on_demand: bool = False)`;
    attribute `on_demand`; `update_interval` = `ON_DEMAND_POLL_INTERVAL` if on demand else `POLL_INTERVAL`; the
    Bluetooth-only `direct_connection` gets the same `on_demand`.
  - `number.ON_DEMAND_MAX_POLL_INTERVAL_SECONDS = 3600`.
  - pytest marker `held_connection` (conftest autouse fixture patches `custom_components.mobius._is_on_demand` to
    return `False`).

- [ ] **Step 1: Write the failing tests** (`tests/test_on_demand.py`)

```python
def test_on_demand_only_with_exactly_one_device():
    # MockConfigEntry with 1 device -> _is_on_demand True; with 2 -> False

async def test_coordinator_interval(hass):
    assert MobiusDeviceCoordinator(hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID, on_demand=True).update_interval == timedelta(hours=1)
    assert MobiusDeviceCoordinator(hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID).update_interval == POLL_INTERVAL

async def test_join_hands_on_demand_to_the_gateway_connection(hass):
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True, on_demand=True)
    assert group.on_demand is True and group.gateway_connection.on_demand is True

async def test_bluetooth_only_connection_is_on_demand(hass):
    # MobiusDeviceCoordinator(..., bluetooth_only=True, on_demand=True).direct_connection.on_demand is True

async def test_one_device_setup_runs_on_demand(hass):
    # full setup of a one-device entry (pattern: tests/test_number.py _pump_entry)
    assert entry.runtime_data.on_demand is True
    assert coordinator.update_interval == timedelta(hours=1)
    assert registry.group(PAN_ID).gateway_connection.on_demand is True

async def test_poll_interval_number_defaults_to_an_hour(hass):
    # same setup: state "3600.0"-equivalent (float(state.state) == 3600.0), attributes["max"] == 3600

async def test_one_device_tank_gets_no_app_notification(hass):
    # same setup: persistent notification f"{DOMAIN}_single_device_tank_{entry.entry_id}" absent
```

- [ ] **Step 2: Run and see them fail** — Expected: FAIL (unknown kwargs / attributes).
- [ ] **Step 3: Implement** the Produces list. `async_setup_entry` computes `on_demand = _is_on_demand(entry)` once and
  passes it to `registry.join`, both `MobiusDeviceCoordinator(...)` calls and `MobiusRuntimeData`.
  `PollIntervalNumber.__init__`: when `entry.runtime_data.on_demand`, `_attr_native_max_value = 3600` and default
  `ON_DEMAND_POLL_INTERVAL.total_seconds()` (a restored value still wins, as upstream).
  `_notify_single_device_tank`: dismiss (do not post) when `len(...) != 1 or _is_on_demand(entry)` — its text ("the
  app can't connect while this integration is running") is false on demand. Register the marker in `pytest.ini`
  `markers` and the autouse fixture in `tests/conftest.py`, like `no_advertisements`.
- [ ] **Step 4: Run the file** — Expected: pass.
- [ ] **Step 5: Full suite.** Expected to break (one-device full setup, upstream behaviour) and to get only
  `@pytest.mark.held_connection`: `tests/test_number.py::test_poll_interval_number_created_on_tank_device_with_default`,
  `tests/test_init.py::test_single_device_tank_notifies`, `::test_the_notification_comes_back_after_a_reload`,
  `::test_the_notification_goes_away_when_the_entry_is_unloaded`. Then: green.
- [ ] **Step 6: Commit** — the files above; message `feat(mobius): on-demand mode for a one-device tank (1 h check)`.

---

### Task 3: Every operation holds the link

**Files:**
- Modify: `custom_components/mobius/const.py`, `custom_components/mobius/coordinator.py` (`async_tank_broadcast`
  ~361-401, `_async_update_data` ~847-864, new methods near `async_get_connected_device` ~897),
  `custom_components/mobius/entity.py:137-155`, `custom_components/mobius/services.py` (`_resolve_group` ~197-206 and
  both handlers ~187, ~225), `custom_components/mobius/websocket_api.py` (`_member_schedule_command` ~399-435),
  `custom_components/mobius/__init__.py:402` (clock sync call)
- Test: `tests/test_on_demand.py`

**Interfaces:**
- Consumes: `MobiusConnectionManager.hold`, `IDLE_DISCONNECT_AFTER` (Task 1); `on_demand` on coordinator/group, `MobiusRuntimeData(on_demand=)`, `registry.join(on_demand=)` (Task 2).
- Produces:
  - `const.CHECK_REASON = "hourly check"`, `const.REFRESH_REASON = "refresh after write"`.
  - `MobiusDeviceCoordinator._connection() -> Optional[MobiusConnectionManager]` — `direct_connection` when Bluetooth-only, else the group's `gateway_connection`, else `None`.
  - `MobiusDeviceCoordinator.async_hold_connection(reason: str)` — `@contextlib.asynccontextmanager`, yields `None`;
    `hold(reason)` on `_connection()`, or nothing when it is `None`.
  - `MobiusDeviceCoordinator._next_poll_reason: Optional[str] = None` — a one-shot reason for the next poll.
  - `async_tank_broadcast(coordinators, action, applies=None, reason: str = "tank action")`.
  - services: `_resolved_group(hass, device_id: str, reason: str)` — async context manager yielding
    `(target_serial, target_coordinator, support, members)` while holding the target's link; replaces `_resolve_group`.

- [ ] **Step 1: Write the failing tests**

```python
async def test_poll_reason_and_check_line(hass, caplog):
    # on-demand one-device group (registry.join(..., prefer_as_gateway=True, on_demand=True)), coordinator on_demand=True,
    # _patched_link(conn, make_device=_make_fake_pump_device); link closed -> await coordinator.async_refresh()
    assert "connected for hourly check in" in caplog.text
    assert "hourly check OK -- speed 44.7 %, clock off by" in caplog.text
    # refresh again within 10 s (link open) -> "refresh after write OK" and no second connect

async def test_poll_reason_comes_from_next_poll_reason_once(hass):
    # coordinator._next_poll_reason = RECOVERY_CHECK_REASON -> the poll's hold uses it; afterwards it is None

async def test_write_and_its_refresh_share_one_connection(hass, freezer):
    # on-demand one-device tank registered like tests/test_services.py (_register_real_device), real coordinator,
    # _patched_link device with get_device_info -> pump live info, set_pump_schedule AsyncMock;
    # await async_handle_write_schedule_group(hass, call with tests.test_services._pump_points_dict())
    # await hass.async_block_till_done()                        # the refresh after the write runs
    assert len(devices) == 1                                   # one connect for write + refresh
    await _advance(hass, freezer, 11); devices[0].disconnect.assert_awaited_once()

async def test_a_slow_write_is_never_cut(hass, freezer):
    # set_pump_schedule awaits an asyncio.Event; start the service call as a task; _advance 60 s;
    # disconnect not awaited; set the event; finish; _advance 11 -> disconnect awaited once

async def test_entity_action_holds_with_its_reason():
    # MagicMock coordinator; await async_run_on_device(coordinator, AsyncMock(), "Failed to reboot X")
    coordinator.async_hold_connection.assert_called_once_with("reboot X")

async def test_tank_broadcast_holds_each_device_it_uses():
    # MagicMock gateway coordinator (bluetooth_only=False); async_tank_broadcast([c], action, reason="clock sync")
    c.async_hold_connection.assert_called_once_with("clock sync")

async def test_read_schedule_group_holds_the_link(hass):
    # websocket read_schedule_group against a coordinator whose async_hold_connection is a MagicMock
    # -> called once with "read_schedule_group"

async def test_hold_without_a_gateway_is_a_no_op(hass):
    # coordinator whose pan_id has no group: `async with coordinator.async_hold_connection("x"): pass` does not raise
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.**
  - `_async_update_data`: reason = `_next_poll_reason`, else `REFRESH_REASON` when `_connection()` is connected, else
    `CHECK_REASON`; clear `_next_poll_reason`; wrap `await self._fetch()` in `async with self.async_hold_connection(reason)`
    (inside the existing `try`, so the grace logic is unchanged). On success with `on_demand`: INFO
    `"%s: %s OK -- speed %s, clock off by %s"` — speed `f"{speed_percent:g} %"` from `data["telemetry"]` or `"n/a"`,
    drift `f"{clock_drift:+d} s"` or `"unknown"`.
  - `async_tank_broadcast`: each `await action(await coordinator.async_get_connected_device())` runs inside
    `async with coordinator.async_hold_connection(reason)`; `__init__._async_check_tank_time` passes `reason="clock sync"`.
  - `entity.async_run_on_device`: body inside `async with coordinator.async_hold_connection(failure.removeprefix("Failed to "))`
    (the failure text already names the action; callers unchanged).
  - `services`: both handlers' whole bodies run inside `async with _resolved_group(hass, call.data["device_id"], SERVICE_…) as (...)`
    (reasons `write_schedule_group`, `set_schedule_intensity`), so `_after_write`'s refresh starts while the link is held.
  - `websocket_api._member_schedule_command`: `await handler(...)` inside
    `async with coordinator.async_hold_connection(msg["type"].removeprefix(f"{DOMAIN}/"))`. The 60-s schedule cache is untouched.
  - Callers keep calling `coordinator.async_get_connected_device()` inside the hold (existing tests mock it).
- [ ] **Step 4: Run the file** — pass.
- [ ] **Step 5: Full suite** — green; no marker expected in this task.
- [ ] **Step 6: Commit** — message `feat(mobius): hold the link for every operation; hourly check log line`.

---

### Task 4: The only gateway stays; one check after a failure

**Files:**
- Modify: `custom_components/mobius/gateway_registry.py` (`record_gateway_failure` ~497-549),
  `custom_components/mobius/__init__.py` (`_async_revalidate_tank` ~234-273),
  `custom_components/mobius/coordinator.py` (`async_seen_advertising` ~1073-1083)
- Test: `tests/test_on_demand.py`; marker only: see Step 5

**Interfaces:**
- Consumes: `recheck_wanted`, `RECOVERY_CHECK_REASON` (Task 1); `group.on_demand`, `runtime.on_demand` (Task 2);
  `_connection()`, `_next_poll_reason` (Task 3).
- Produces: no new names.

- [ ] **Step 1: Write the failing tests**

```python
async def test_failures_never_drop_the_only_gateway(hass):
    # on-demand group; three record_gateway_failure(PAN_ID, group.generation, gone=True) -> each returns False
    assert group.gateway_serial == PUMP_SERIAL and group.gateway_connection is conn and not conn.retired
    assert group.consecutive_gateway_failures == 3

async def test_failed_hourly_check_goes_unavailable_and_keeps_the_gateway(hass, freezer):
    # on-demand coordinator: one good poll; freezer.tick(3600); ensure_connected -> DeviceNotAdvertising; refresh
    assert coordinator.last_update_success is False and registry.group(PAN_ID).gateway_serial == PUMP_SERIAL

async def test_tank_check_leaves_an_idle_closed_gateway_alone(hass):
    # tests.test_init._make_registry_with_gateway; gateway._device = None; not in the Bluetooth cache;
    # entry.runtime_data = MobiusRuntimeData(on_demand=True); await _async_revalidate_tank(hass, entry)
    # -> bluetooth.async_request_active_scan not awaited, registry.join not called, no mesh read
    # same with the gateway connected -> discover_mesh_peers_auto not awaited

async def test_tank_check_re_election_keeps_on_demand(hass):
    # group without gateway, runtime on_demand=True -> registry.join awaited with on_demand=True

async def test_advertisement_after_a_failure_triggers_one_check(hass):
    # on-demand coordinator, conn.recheck_wanted = True, async_request_refresh = AsyncMock()
    coordinator.async_seen_advertising(); coordinator.async_seen_advertising(); await hass.async_block_till_done()
    coordinator.async_request_refresh.assert_awaited_once()
    assert coordinator._next_poll_reason == RECOVERY_CHECK_REASON and conn.recheck_wanted is False

async def test_no_check_on_advertisement_in_normal_running(hass):
    # recheck_wanted False -> async_seen_advertising requests nothing; held mode with recheck_wanted True -> nothing

async def test_failed_recovery_check_does_not_rearm(hass):
    # after the triggered check fails (ensure_connected -> DeviceNotAdvertising), conn.recheck_wanted is False
    # and a further async_seen_advertising() requests no refresh
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.**
  - `record_gateway_failure`: after `consecutive_gateway_failures += 1`, when `group.on_demand`: DEBUG line, return
    `False` (no promotion, gone or not). Held mode unchanged.
  - `_async_revalidate_tank`: the re-election `registry.join(...)` passes `on_demand=runtime.on_demand if runtime else False`;
    right after the no-gateway block, `return` when `runtime is not None and runtime.on_demand` (no mesh read, no
    active scan — the link is closed between operations and a one-device tank has no peers).
  - `async_seen_advertising`: first, when `on_demand` and `_connection()` has `recheck_wanted`: clear it, set
    `_next_poll_reason = RECOVERY_CHECK_REASON`, INFO `"%s is advertising again after a failure -- checking it now"`,
    `hass.async_create_task(self.async_request_refresh())`; then the existing absent logic as before.
- [ ] **Step 4: Run the file** — pass.
- [ ] **Step 5: Full suite.** Candidates for `@pytest.mark.held_connection` only if they fail (one-device full setup
  testing the mesh read): `tests/test_sensor.py::test_mesh_address_sensor_carries_last_seen_as_an_attribute`,
  `tests/test_init.py::test_revalidate_auto_migrates_device_found_on_different_tracked_tank`,
  `tests/test_init.py::TestRevalidateProactiveCacheCheck::test_requests_active_scan_when_not_connected_and_not_in_cache`.
  Tests that build `MobiusRuntimeData` by hand run in held mode and must pass untouched. Then: green.
- [ ] **Step 6: Commit** — message `feat(mobius): keep the only gateway on demand; check once on the next advertisement`.

---

### Task 5: The clock decides on fresh readings only

**Files:**
- Modify: `custom_components/mobius/coordinator.py` (`_async_update_data`), `custom_components/mobius/__init__.py`
  (`MobiusRuntimeData`, `_clock_problems` ~336, `_async_check_tank_time` ~359)
- Test: `tests/test_on_demand.py`

**Interfaces:**
- Consumes: `runtime.on_demand` (Task 2); `reason="clock sync"` broadcast (Task 3).
- Produces: `MobiusDeviceCoordinator.read_count: int` (successful `_fetch` results; the grace path does not count);
  `MobiusRuntimeData.clock_read_counts: dict[str, int]`; `_take_fresh_reads(runtime) -> set[str]` (serials whose
  `read_count` changed since the last call; records them); `_clock_problems(hass, runtime, serials: Optional[set[str]] = None)`.

- [ ] **Step 1: Write the failing tests** (use `tests.test_init._clock_entry(hass, data, on_demand=True)`)

```python
async def test_each_reading_is_used_once(hass):
    # drift 125; coordinator.read_count = 1 -> check -> set_time_to_now awaited once
    # runtime.last_time_sync = None (cooldown over), same read_count -> check -> still once
    # read_count = 2 -> check -> twice

async def test_reading_from_the_cooldown_is_not_used_later(hass):
    # read_count = 1, runtime.last_time_sync = time.monotonic() -> check -> no sync
    # runtime.last_time_sync = None, same read_count -> check -> no sync

async def test_hourly_check_corrects_the_clock_on_the_same_connection(hass):
    # on-demand one-device coordinator, poll whose metadata epoch is 600 s behind (as in
    # tests/test_init.py::test_a_poll_with_a_drifting_clock_triggers_a_sync), listener wired as in async_setup_entry
    # -> set_time_to_now awaited once and len(devices) == 1
```

- [ ] **Step 2: Run and see them fail.**
- [ ] **Step 3: Implement.** `_async_check_tank_time` calls `_take_fresh_reads(runtime)` right after the
  `runtime is None` check — before the enabled / running / cooldown checks, so a reading is used at most once whether
  or not it was acted on — and passes the result to `_clock_problems` only when `runtime.on_demand` (held mode passes
  `None` = all coordinators, as upstream). Threshold, time-zone fix, switch and the existing INFO lines ("clock drift
  of %+d s detected …", "clock synced via …") are unchanged; they are the clock-correction log line.
- [ ] **Step 4: Run the file** — pass. **Step 5: Full suite** — green (existing clock tests untouched).
- [ ] **Step 6: Commit** — message `fix(mobius): on demand, sync the clock only on a fresh reading`.

---

### Task 6: Fork identity, docs and the whole suite

**Files:**
- Modify: `custom_components/mobius/manifest.json`, `README.md`, `CHANGELOG.md`

**Interfaces:**
- Consumes: everything above (documentation only).
- Produces: version `0.13.0+sambrix.1`.

- [ ] **Step 1: manifest.json** — `"version": "0.13.0+sambrix.1"`, `"codeowners": ["@sambrix-labs"]`,
  `"documentation": "https://github.com/sambrix-labs/ha-mobius"`,
  `"issue_tracker": "https://github.com/sambrix-labs/ha-mobius/issues"`.
- [ ] **Step 2: README.md** — a short `## Sambrix fork` section right after the intro: fork of r3pek/ha-mobius 0.13.0;
  a tank with one device connects on demand (link closed 10 s after the last use), checks the device every hour
  (poll-interval number default and max 3600 s; HA's "Enable polling for updates" must be on), keeps that device as
  gateway after a failure, re-checks it on its next advertisement after a failure, syncs the clock only on a fresh
  reading; tanks with two or more devices behave exactly as upstream. Why: an Axis 90 whose Bluetooth hung every
  0.5–2.5 h under a permanent connection. Install via HACS custom repository `https://github.com/sambrix-labs/ha-mobius`.
- [ ] **Step 3: CHANGELOG.md** — a `## 0.13.0+sambrix.1` section above `## 0.13.0`, 3–5 bullets with the same content.
- [ ] **Step 4: Full suite** — `.venv/bin/python -m pytest tests/ -q -p no:cacheprovider > <scratchpad>/suite.log 2>&1; tail -3 <scratchpad>/suite.log`.
  Expected: everything passes except the baseline `test_update.py::test_newer_driver_firmware_is_shown_as_an_update`;
  `tests/test_manifest.py` passes with the new version. Also `git diff --stat main -- tests/ | cat` and confirm the only
  changes to pre-existing test files are `@pytest.mark.held_connection` lines (and the conftest fixture).
- [ ] **Step 5: Commit** — `git add custom_components/mobius/manifest.json README.md CHANGELOG.md`;
  message `chore: 0.13.0+sambrix.1 -- Sambrix fork identity and docs`.

---

## After the build (not in this plan — each step needs Godwin's OK, never right before a feed)

- Push the branch, merge, tag `v0.13.0-sambrix.1`. HACS: `hacs.json` has `zip_release: true` (`mobius.zip` release
  asset) and the release workflow is Forgejo-only, so the GitHub release needs that zip (built with the frontend), or
  the fork sets `zip_release` off — decide before installing.
- Install (spec §7): remove the current Mobius entry and the r3pek HACS repo → add `sambrix-labs/ha-mobius` as a HACS
  custom repository → install → restart HA → add the pump (discovery) → turn polling on in the entry's System options
  → update the portal env (`HA_PUMP_DEVICE`, speed sensor) if ids changed.
- Watch 72 h: no "not advertising"; HA log shows ≈ 1 connect per hour plus one per portal action, each followed by
  "disconnected after 10s idle"; hourly "hourly check OK" with clock offset under 60 s or a correction; Pause/Resume,
  an Apex feed and Cntl_A1 verified from the portal.
