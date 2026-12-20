"""Connect on demand: a one-device tank connects only to act and closes the
link IDLE_DISCONNECT_AFTER after the last use."""

import asyncio
import contextlib
import logging
from datetime import timedelta
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from homeassistant.helpers.update_coordinator import UpdateFailed
from homeassistant.core import State
from tests.common import (
    MockConfigEntry, async_fire_time_changed, async_get_persistent_notifications, mock_restore_cache_with_extra_data,
)

from custom_components.mobius import MobiusRuntimeData, _is_on_demand
from custom_components.mobius.const import (
    CONF_DEVICES, CONF_SERIAL, CONNECT_TIMEOUT, DOMAIN, GATEWAY_FAILURE_THRESHOLD, POLL_INTERVAL,
    RECOVERY_CHECK_REASON,
)
from custom_components.mobius.coordinator import (
    ConnectFailed, DeviceNotAdvertising, MobiusConnectionManager, MobiusDeviceCoordinator,
)
from custom_components.mobius.coordinator import async_tank_broadcast
from custom_components.mobius.entity import async_run_on_device
from custom_components.mobius.services import async_handle_write_schedule_group
from custom_components.mobius.websocket_api import handle_read_schedule_group
from tests.test_coordinator import PAN_ID, PUMP_SERIAL, _make_fake_pump_device, _make_registry
from tests.test_number import _pump_entry
from tests.test_services import _call, _pump_points_dict, _register_real_device


def _fake_link_device(device=None) -> MagicMock:
    """A device link that is connected until disconnect() is awaited."""
    device = MagicMock() if device is None else device
    device.is_connected = True
    device.connect = AsyncMock()

    def _disconnected():
        device.is_connected = False

    device.disconnect = AsyncMock(side_effect=_disconnected)
    return device


@contextlib.contextmanager
def _patched_link(manager, make_device=MagicMock):
    """Every connect of `manager` creates a fake link device; yields the
    list of them in creation order."""
    devices = []

    def _new(*_args, **_kwargs):
        devices.append(_fake_link_device(make_device()))
        return devices[-1]

    with patch("custom_components.mobius.coordinator.MobiusDevice", side_effect=_new), \
            patch.object(manager, "_resolve_current_ble_device", AsyncMock(return_value=MagicMock())):
        yield devices


async def _advance(hass, freezer, seconds) -> None:
    freezer.tick(seconds)
    async_fire_time_changed(hass)
    await hass.async_block_till_done()


def _manager(hass, on_demand=True) -> MobiusConnectionManager:
    return MobiusConnectionManager(hass, PUMP_SERIAL, asyncio.Semaphore(2), on_demand=on_demand)


@pytest.fixture(autouse=True)
def _info_logs(caplog):
    caplog.set_level(logging.INFO, logger="custom_components.mobius")


async def test_idle_link_closes_after_10_s(hass, freezer, caplog):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
        await _advance(hass, freezer, 9)
        devices[0].disconnect.assert_not_awaited()
        await _advance(hass, freezer, 2)
        devices[0].disconnect.assert_awaited_once()
    assert manager.is_connected is False
    assert "disconnected after 10s idle (held" in caplog.text


async def test_intentional_close_is_not_a_loss(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
        await _advance(hass, freezer, 9)
        await _advance(hass, freezer, 2)
        devices[0].disconnect.assert_awaited_once()
    assert manager._lost_since is None and manager.lost_for() == 0.0


async def test_no_close_while_an_operation_is_in_flight(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        async with manager.hold("write_schedule_group"):
            await manager.ensure_connected()
            await _advance(hass, freezer, 60)
            devices[0].disconnect.assert_not_awaited()
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()


async def test_overlapping_operations_close_after_the_last(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        first, second = manager.hold("hourly check"), manager.hold("write_schedule_group")
        await first.__aenter__()
        await second.__aenter__()
        await manager.ensure_connected()
        await first.__aexit__(None, None, None)
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_not_awaited()
        await second.__aexit__(None, None, None)
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()


async def test_new_activity_rearms_the_timer(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
        await _advance(hass, freezer, 8)
        async with manager.hold("write_schedule_group"):
            await manager.ensure_connected()
        await _advance(hass, freezer, 3)  # t+11
        devices[0].disconnect.assert_not_awaited()
        await _advance(hass, freezer, 8)  # t+19
        devices[0].disconnect.assert_awaited_once()
        assert len(devices) == 1


async def test_unheld_use_rearms_the_timer(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        await manager.ensure_connected()
        await _advance(hass, freezer, 8)
        await manager.ensure_connected()
        await _advance(hass, freezer, 3)
        devices[0].disconnect.assert_not_awaited()
        await _advance(hass, freezer, 8)
        devices[0].disconnect.assert_awaited_once()


async def test_hold_taken_while_the_idle_close_waits_keeps_the_link(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        await manager.ensure_connected()
        async with manager._lock:
            await _advance(hass, freezer, 11)  # the idle close now waits on the lock
            hold = manager.hold("write_schedule_group")
            await hold.__aenter__()
        await hass.async_block_till_done(wait_background_tasks=True)
        devices[0].disconnect.assert_not_awaited()
        assert await manager.ensure_connected() is devices[0]
        await hold.__aexit__(None, None, None)
    await manager.disconnect()


async def test_operation_during_idle_close_waits_and_reconnects(hass, freezer):
    manager = _manager(hass)
    release = asyncio.Event()
    with _patched_link(manager) as devices:
        await manager.ensure_connected()

        async def _slow_disconnect():
            await release.wait()
            devices[0].is_connected = False

        devices[0].disconnect.side_effect = _slow_disconnect
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()

        async def _operation():
            async with manager.hold("write_schedule_group"):
                return await manager.ensure_connected()

        task = hass.async_create_task(_operation())
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        got = await task
        assert got is devices[1]
        assert len(devices) == 2


async def test_idle_close_swallows_disconnect_errors(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        await manager.ensure_connected()
        devices[0].disconnect.side_effect = IOError("adapter gone")
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()
    assert manager.is_connected is False


async def test_unload_disconnect_cancels_the_idle_timer(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
        await manager.disconnect()
        assert manager._idle_unsub is None
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()


async def test_unload_disconnect_waits_for_a_running_idle_close(hass, freezer):
    manager = _manager(hass)
    release = asyncio.Event()
    with _patched_link(manager) as devices:
        await manager.ensure_connected()

        async def _slow_disconnect():
            await release.wait()
            devices[0].is_connected = False

        devices[0].disconnect.side_effect = _slow_disconnect
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()

        unload = hass.async_create_task(manager.disconnect())
        for _ in range(5):
            await asyncio.sleep(0)
        assert not unload.done()
        release.set()
        await unload
        assert devices[0].is_connected is False


async def test_hung_idle_close_gives_up_after_the_connect_timeout(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        await manager.ensure_connected()
        devices[0].disconnect.side_effect = asyncio.Event().wait  # never finishes
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()
        await _advance(hass, freezer, CONNECT_TIMEOUT + 1)

        async def _operation():
            async with manager.hold("write_schedule_group"):
                return await manager.ensure_connected()

        # A background task: async_block_till_done() would wait on a hung one.
        task = hass.async_create_background_task(_operation(), "operation after a hung close")
        for _ in range(5):
            await asyncio.sleep(0)
        if not task.done():  # cancel, or teardown would hang on them
            task.cancel()
            manager._idle_closing.cancel()
            pytest.fail("ensure_connected() still waits on the hung idle close")
        assert task.result() is devices[1]
    await manager.disconnect()


async def test_unheld_ensure_connected_still_idles(hass, freezer):
    manager = _manager(hass)
    with _patched_link(manager) as devices:
        await manager.ensure_connected()
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()
    assert manager.is_connected is False


async def test_connect_is_logged_with_its_reason(hass, caplog):
    manager = _manager(hass)
    with _patched_link(manager):
        async with manager.hold("write_schedule_group"):
            await manager.ensure_connected()
    assert "connected for write_schedule_group in" in caplog.text
    await manager.disconnect()


async def test_connect_is_logged_with_the_first_holders_reason(hass, caplog):
    manager = _manager(hass)
    with _patched_link(manager):
        async with manager.hold("hourly check"), manager.hold("write_schedule_group"):
            await manager.ensure_connected()
    assert "connected for hourly check in" in caplog.text
    await manager.disconnect()


async def test_not_advertising_logs_the_power_cycle_hint(hass, caplog):
    manager = _manager(hass)
    with _patched_link(manager):
        manager._resolve_current_ble_device.return_value = None
        with pytest.raises(DeviceNotAdvertising):
            async with manager.hold("hourly check"):
                await manager.ensure_connected()
    assert "connect FAILED for hourly check: not advertising" in caplog.text and "power-cycle" in caplog.text
    assert manager.recheck_wanted is True


async def test_connect_error_raises_connect_failed(hass, caplog):
    manager = _manager(hass)
    with _patched_link(manager) as devices, \
            patch("custom_components.mobius.coordinator._connect", AsyncMock(side_effect=IOError("boom"))):
        with pytest.raises(ConnectFailed) as raised:
            async with manager.hold("hourly check"):
                await manager.ensure_connected()
    assert isinstance(raised.value, UpdateFailed)
    assert f"Error connecting to {PUMP_SERIAL}: boom" in str(raised.value)
    assert devices == []
    assert "connect FAILED for hourly check: " in caplog.text


async def test_operation_failure_is_logged_and_wants_a_recheck(hass, caplog):
    manager = _manager(hass)
    with _patched_link(manager):
        with pytest.raises(IOError):
            async with manager.hold("write_schedule_group"):
                await manager.ensure_connected()
                raise IOError("timed out")
    assert "write_schedule_group FAILED: timed out" in caplog.text and manager.recheck_wanted is True
    await manager.disconnect()


async def test_recheck_flag_rules(hass):
    manager = _manager(hass)
    assert manager.recheck_wanted is False
    with pytest.raises(IOError):
        async with manager.hold(RECOVERY_CHECK_REASON):
            raise IOError("timed out")
    assert manager.recheck_wanted is False

    manager.recheck_wanted = True
    with _patched_link(manager):
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
    assert manager.recheck_wanted is False
    await manager.disconnect()


async def test_hold_that_never_used_the_link_keeps_the_recheck(hass):
    manager = _manager(hass)
    manager.recheck_wanted = True
    async with manager.hold("read_schedule_group"):  # answered from the cache
        pass
    assert manager.recheck_wanted is True


async def test_refusal_before_connecting_is_no_failure(hass, caplog):
    manager = _manager(hass)
    for wanted in (False, True):
        manager.recheck_wanted = wanted
        with pytest.raises(ValueError):
            async with manager.hold("write_schedule_group"):
                raise ValueError("too many points")
        assert manager.recheck_wanted is wanted
    assert "FAILED" not in caplog.text


async def test_overlapping_holds_share_the_use_of_the_link(hass):
    manager = _manager(hass)
    manager.recheck_wanted = True
    with _patched_link(manager):
        async with manager.hold("write_schedule_group"):
            async with manager.hold("refresh after write"):
                await manager.ensure_connected()
    assert manager.recheck_wanted is False
    await manager.disconnect()


async def test_held_mode_never_idles_or_logs(hass, freezer, caplog):
    manager = _manager(hass, on_demand=False)
    with _patched_link(manager) as devices:
        async with manager.hold("hourly check"):
            await manager.ensure_connected()
        await _advance(hass, freezer, 3600)
        devices[0].disconnect.assert_not_awaited()
        with pytest.raises(IOError):
            async with manager.hold("write_schedule_group"):
                raise IOError("timed out")
    assert "connected for" not in caplog.text
    assert "disconnected after" not in caplog.text
    assert "FAILED" not in caplog.text
    assert manager.recheck_wanted is False
    await manager.disconnect()


# --- Task 2: a one-device tank runs on demand ---------------------------------

def test_on_demand_only_with_exactly_one_device():
    def entry(n):
        return MockConfigEntry(domain=DOMAIN, data={CONF_DEVICES: [{CONF_SERIAL: f"S{i}"} for i in range(n)]})

    assert _is_on_demand(entry(1)) is True
    assert _is_on_demand(entry(2)) is False


async def test_coordinator_interval(hass):
    assert MobiusDeviceCoordinator(
        hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID, on_demand=True,
    ).update_interval == timedelta(hours=1)
    assert MobiusDeviceCoordinator(
        hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID,
    ).update_interval == POLL_INTERVAL


async def test_join_hands_on_demand_to_the_gateway_connection(hass):
    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True, on_demand=True)
    assert group.on_demand is True and group.gateway_connection.on_demand is True


async def test_join_without_on_demand_stays_held(hass):
    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True)
    assert group.on_demand is False and group.gateway_connection.on_demand is False


async def test_bluetooth_only_connection_is_on_demand(hass):
    coordinator = MobiusDeviceCoordinator(
        hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID, bluetooth_only=True, on_demand=True,
    )
    assert coordinator.direct_connection.on_demand is True


async def test_one_device_setup_runs_on_demand(hass):
    async with _pump_entry(hass) as (entry, _device):
        assert entry.runtime_data.on_demand is True
        assert entry.runtime_data.coordinators[PUMP_SERIAL].update_interval == timedelta(hours=1)
        registry = hass.data[DOMAIN]["gateway_registry"]
        assert registry.group(PAN_ID).gateway_connection.on_demand is True


async def test_poll_interval_number_defaults_to_an_hour(hass):
    async with _pump_entry(hass):
        state = hass.states.get("number.mock_title_poll_interval")
        assert float(state.state) == 3600.0
        assert state.attributes["max"] == 3600


async def test_one_device_tank_gets_no_app_notification(hass):
    async with _pump_entry(hass) as (entry, _device):
        assert f"{DOMAIN}_single_device_tank_{entry.entry_id}" not in async_get_persistent_notifications(hass)


async def test_tank_check_rejoin_keeps_the_tank_on_demand(hass):
    """The tank check re-elects a lost gateway with join(); the new gateway
    connection must stay on demand."""
    from custom_components.mobius import _async_revalidate_tank

    async with _pump_entry(hass) as (entry, _device):
        registry = hass.data[DOMAIN]["gateway_registry"]
        group = registry.group(PAN_ID)
        registry._election_settle_seconds = 0
        registry._assign_gateway(group, None)
        await _async_revalidate_tank(hass, entry)
        await hass.async_block_till_done()  # the election runs in the background
        assert group.gateway_connection.on_demand is True


def _restore_poll_interval(hass, seconds) -> None:
    mock_restore_cache_with_extra_data(hass, [(
        State("number.mock_title_poll_interval", str(seconds)),
        {"native_value": seconds, "native_min_value": 10, "native_max_value": 3600,
         "native_step": 5, "native_unit_of_measurement": "s"},
    )])


@pytest.mark.held_connection
async def test_held_mode_clamps_a_restored_interval_to_its_max(hass):
    _restore_poll_interval(hass, 3600.0)
    async with _pump_entry(hass) as (entry, _device):
        assert float(hass.states.get("number.mock_title_poll_interval").state) == 300.0
        assert entry.runtime_data.coordinators[PUMP_SERIAL].update_interval == timedelta(seconds=300)


@pytest.mark.parametrize(("restored", "expected"), [(5.0, 10.0), (1800.0, 1800.0)])
async def test_on_demand_restored_interval_is_kept_within_range(hass, restored, expected):
    _restore_poll_interval(hass, restored)
    async with _pump_entry(hass) as (entry, _device):
        assert float(hass.states.get("number.mock_title_poll_interval").state) == expected
        assert entry.runtime_data.coordinators[PUMP_SERIAL].update_interval == timedelta(seconds=expected)


# --------------------------------------------------------------------------
# Every operation holds the link
# --------------------------------------------------------------------------

def _pump_with_writes() -> MagicMock:
    device = _make_fake_pump_device()
    device.set_pump_schedule = AsyncMock()
    return device


async def _on_demand_pump(hass):
    """An on-demand one-device pump tank, set up without the integration:
    (entry, pump device_id, coordinator, gateway connection)."""
    entry = MockConfigEntry(domain=DOMAIN, data={}, unique_id=f"test-{PAN_ID:04x}")
    entry.add_to_hass(hass)
    device_id = _register_real_device(hass, entry, PUMP_SERIAL)
    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True, on_demand=True)
    coordinator = MobiusDeviceCoordinator(hass, entry, registry, PUMP_SERIAL, PAN_ID, on_demand=True)
    entry.runtime_data = MobiusRuntimeData(coordinators={PUMP_SERIAL: coordinator}, on_demand=True)
    return entry, device_id, coordinator, group.gateway_connection


async def test_poll_reason_and_check_line(hass, caplog):
    _entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    with _patched_link(conn, make_device=_make_fake_pump_device) as devices:
        await coordinator.async_refresh()
        assert coordinator.last_update_success
        assert "connected for hourly check in" in caplog.text
        assert "hourly check OK -- speed 44.7 %, clock off by" in caplog.text
        await coordinator.async_refresh()  # link still open: a refresh after a write
        assert "refresh after write OK -- speed 44.7 %" in caplog.text
        assert len(devices) == 1


async def test_poll_reason_comes_from_next_poll_reason_once(hass, caplog):
    _entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    coordinator._next_poll_reason = RECOVERY_CHECK_REASON
    with _patched_link(conn, make_device=_make_fake_pump_device):
        await coordinator.async_refresh()
    assert f"connected for {RECOVERY_CHECK_REASON} in" in caplog.text
    assert f"{RECOVERY_CHECK_REASON} OK -- speed" in caplog.text
    assert coordinator._next_poll_reason is None


async def test_held_mode_poll_logs_no_check_line(hass, caplog):
    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True)
    entry = MockConfigEntry(domain=DOMAIN, data={})
    entry.add_to_hass(hass)
    coordinator = MobiusDeviceCoordinator(hass, entry, registry, PUMP_SERIAL, PAN_ID)
    with _patched_link(group.gateway_connection, make_device=_make_fake_pump_device):
        await coordinator.async_refresh()
    assert coordinator.last_update_success
    assert " OK -- speed" not in caplog.text


async def test_write_and_its_refresh_share_one_connection(hass, freezer):
    _entry, device_id, coordinator, conn = await _on_demand_pump(hass)
    with _patched_link(conn, make_device=_pump_with_writes) as devices:
        await async_handle_write_schedule_group(hass, _call(device_id, _pump_points_dict()))
        await hass.async_block_till_done()  # the refresh after the write runs
        assert len(devices) == 1
        devices[0].set_pump_schedule.assert_awaited_once()
        devices[0].get_full_poll_batch.assert_awaited()
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()


async def test_a_slow_write_is_never_cut(hass, freezer):
    _entry, device_id, coordinator, conn = await _on_demand_pump(hass)
    writing, released = asyncio.Event(), asyncio.Event()

    async def _slow_write(*_args, **_kwargs):
        writing.set()
        await released.wait()

    def _slow_pump():
        device = _pump_with_writes()
        device.set_pump_schedule = AsyncMock(side_effect=_slow_write)
        return device

    with _patched_link(conn, make_device=_slow_pump) as devices:
        # Not a Home Assistant task: async_block_till_done() would wait for it.
        write = asyncio.create_task(async_handle_write_schedule_group(hass, _call(device_id, _pump_points_dict())))
        await writing.wait()
        await _advance(hass, freezer, 60)
        assert len(devices) == 1
        devices[0].disconnect.assert_not_awaited()
        released.set()
        await write
        await hass.async_block_till_done()
        await _advance(hass, freezer, 11)
        devices[0].disconnect.assert_awaited_once()


async def test_entity_action_holds_with_its_reason():
    coordinator = MagicMock()
    coordinator.async_get_connected_device = AsyncMock()
    action = AsyncMock()
    await async_run_on_device(coordinator, action, "Failed to reboot X")
    coordinator.async_hold_connection.assert_called_once_with("reboot X")
    action.assert_awaited_once()


async def test_tank_broadcast_holds_each_device_it_uses():
    coordinator = MagicMock(bluetooth_only=False, serial=PUMP_SERIAL)
    coordinator.async_get_connected_device = AsyncMock()
    sent, errors = await async_tank_broadcast([coordinator], AsyncMock(), reason="clock sync")
    assert (sent, errors) == ([PUMP_SERIAL], [])
    coordinator.async_hold_connection.assert_called_once_with("clock sync")


async def test_read_schedule_group_holds_the_link(hass):
    from tests.test_websocket_api import _fake_pump_device, _member_device_id, _pump_data, _setup_tank

    entry, _tank_device_id = _setup_tank(hass, {"SN1": _pump_data("Pump")})
    coordinator = entry.runtime_data.coordinators["SN1"]
    coordinator.async_get_connected_device = AsyncMock(return_value=_fake_pump_device([]))
    coordinator.async_hold_connection = MagicMock()
    connection = MagicMock()
    msg = {"id": 1, "type": "mobius/read_schedule_group", "device_id": _member_device_id(hass, entry.entry_id, "SN1")}
    await handle_read_schedule_group.__wrapped__(hass, connection, msg)
    connection.send_error.assert_not_called()
    coordinator.async_hold_connection.assert_called_once_with("read_schedule_group")


async def test_hold_without_a_gateway_is_a_no_op(hass):
    coordinator = MobiusDeviceCoordinator(hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID, on_demand=True)
    assert coordinator._connection() is None
    async with coordinator.async_hold_connection("x"):
        pass


async def test_failures_never_drop_the_only_gateway(hass):
    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True, on_demand=True)
    conn = group.gateway_connection
    for _ in range(3):
        assert await registry.record_gateway_failure(PAN_ID, group.generation, gone=True) is False
    assert group.gateway_serial == PUMP_SERIAL and group.gateway_connection is conn and not conn.retired
    assert group.consecutive_gateway_failures == 3


async def test_failed_hourly_check_goes_unavailable_and_keeps_the_gateway(hass, freezer):
    _entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    with _patched_link(conn, make_device=_make_fake_pump_device):
        await coordinator.async_refresh()
        assert coordinator.last_update_success
        conn._resolve_current_ble_device.return_value = None  # not advertising from now on
        for _ in range(GATEWAY_FAILURE_THRESHOLD):  # enough failed checks to promote in held mode
            await _advance(hass, freezer, 3600)
            await coordinator.async_refresh()
            assert coordinator.last_update_success is False
    assert coordinator.registry.group(PAN_ID).gateway_serial == PUMP_SERIAL


async def test_tank_check_leaves_an_idle_closed_gateway_alone(hass):
    from custom_components.mobius import _async_revalidate_tank
    from custom_components.mobius.const import CONF_PAN_ID
    from tests.test_init import _make_registry_with_gateway

    registry, group = _make_registry_with_gateway(hass, PAN_ID, PUMP_SERIAL, [])
    fake_device = group.gateway_connection._device
    entry = MockConfigEntry(domain=DOMAIN, data={CONF_PAN_ID: PAN_ID, CONF_DEVICES: [{CONF_SERIAL: PUMP_SERIAL}]})
    entry.add_to_hass(hass)
    entry.runtime_data = MobiusRuntimeData(on_demand=True)

    group.gateway_connection._device = None  # closed between operations
    with patch("custom_components.mobius._find_in_bluetooth_cache", return_value=None), \
            patch("custom_components.mobius.bluetooth.async_request_active_scan", AsyncMock()) as scan, \
            patch.object(registry, "join", AsyncMock()) as join:
        await _async_revalidate_tank(hass, entry)
        group.gateway_connection._device = fake_device  # open for an operation
        await _async_revalidate_tank(hass, entry)
    scan.assert_not_awaited()
    join.assert_not_called()
    group.gateway_connection.ensure_connected.assert_not_awaited()
    fake_device.discover_mesh_peers_auto.assert_not_awaited()


def _capture_advertisement_callback(hass, entry, coordinator):
    """The callback _async_watch_advertisements() registers with Home
    Assistant's Bluetooth, for feeding it advertisements."""
    from custom_components.mobius import _async_watch_advertisements

    callbacks = []

    def fake_register(_hass, cb, _matcher, _mode):
        callbacks.append(cb)
        return lambda: None

    with patch("custom_components.mobius.bluetooth.async_register_callback", side_effect=fake_register):
        _async_watch_advertisements(hass, entry, {PUMP_SERIAL: coordinator})
    return callbacks[0]


def _pump_advertisement():
    from tests.test_config_flow import _make_discovery_info
    from tests.test_coordinator import PUMP_ADDRESS, REAL_PUMP_PAYLOAD

    return _make_discovery_info(PUMP_ADDRESS, REAL_PUMP_PAYLOAD)


async def test_advertisement_after_a_failure_triggers_one_check(hass, caplog):
    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    on_advertisement = _capture_advertisement_callback(hass, entry, coordinator)
    conn.recheck_wanted = True
    coordinator.async_request_refresh = AsyncMock()
    on_advertisement(_pump_advertisement(), None)  # the gateway's own advertisement
    on_advertisement(_pump_advertisement(), None)
    await hass.async_block_till_done()
    coordinator.async_request_refresh.assert_awaited_once()
    assert coordinator._next_poll_reason == RECOVERY_CHECK_REASON and conn.recheck_wanted is False
    assert f"{PUMP_SERIAL} is advertising again after a failure -- checking it now" in caplog.text


async def test_absent_device_advertising_after_a_failure_is_checked_once(hass):
    coordinator = MobiusDeviceCoordinator(
        hass, MagicMock(), _make_registry(hass), PUMP_SERIAL, PAN_ID, bluetooth_only=True, on_demand=True,
    )
    coordinator.absent = True
    coordinator.direct_connection.recheck_wanted = True
    coordinator.async_request_refresh = AsyncMock()
    coordinator.async_seen_advertising()
    await hass.async_block_till_done()
    coordinator.async_request_refresh.assert_awaited_once()
    assert not coordinator.absent and coordinator._next_poll_reason == RECOVERY_CHECK_REASON


async def test_no_check_on_advertisement_in_normal_running(hass):
    _entry, _device_id, coordinator, _conn = await _on_demand_pump(hass)
    coordinator.async_request_refresh = AsyncMock()
    coordinator.async_seen_advertising()

    registry = _make_registry(hass)
    group = await registry.join(PAN_ID, PUMP_SERIAL, rssi=-50, prefer_as_gateway=True)
    held = MobiusDeviceCoordinator(hass, MagicMock(), registry, PUMP_SERIAL, PAN_ID)
    held.async_request_refresh = AsyncMock()
    group.gateway_connection.recheck_wanted = True
    held.async_seen_advertising()
    await hass.async_block_till_done()

    coordinator.async_request_refresh.assert_not_awaited()
    held.async_request_refresh.assert_not_awaited()
    assert held._next_poll_reason is None


async def test_failed_recovery_check_does_not_rearm(hass):
    _entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    conn.recheck_wanted = True
    with _patched_link(conn, make_device=_make_fake_pump_device):
        conn._resolve_current_ble_device.return_value = None  # still not advertising when connected to
        coordinator.async_seen_advertising()
        await hass.async_block_till_done()  # the check runs and fails
    assert coordinator.last_update_success is False and conn.recheck_wanted is False

    coordinator.async_request_refresh = AsyncMock()
    coordinator.async_seen_advertising()
    await hass.async_block_till_done()
    coordinator.async_request_refresh.assert_not_awaited()
    await coordinator.async_shutdown()  # the refresh debouncer's cooldown timer


# Home Assistant calls the advertisement callback only when the payload
# changes, and a pump's never does: the 1-min tank check finds the
# advertisement in its Bluetooth cache instead.

async def _failed_check(hass, coordinator, conn):
    with _patched_link(conn, make_device=_make_fake_pump_device):
        conn._resolve_current_ble_device.return_value = None  # not advertising
        await coordinator.async_refresh()
    assert coordinator.last_update_success is False and conn.recheck_wanted is True


@contextlib.contextmanager
def _advertised(seconds_after_failure, conn):
    """The pump's unchanged advertisement in Home Assistant's Bluetooth
    cache, received `seconds_after_failure` after the failure."""
    info = _pump_advertisement()
    info.time = conn.recheck_since + seconds_after_failure
    with patch("custom_components.mobius.coordinator.bluetooth.async_discovered_service_info", return_value=[info]):
        yield


async def _tank_check(hass, entry) -> None:
    from custom_components.mobius import _async_revalidate_tank

    await _async_revalidate_tank(hass, entry)
    await hass.async_block_till_done()


async def test_tank_check_recovers_once_when_advertising_after_a_failure(hass, caplog):
    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    await _failed_check(hass, coordinator, conn)
    coordinator.async_request_refresh = AsyncMock()
    with _advertised(1, conn):
        await _tank_check(hass, entry)
        await _tank_check(hass, entry)
    coordinator.async_request_refresh.assert_awaited_once()
    assert coordinator._next_poll_reason == RECOVERY_CHECK_REASON and conn.recheck_wanted is False
    assert f"{PUMP_SERIAL} is advertising again after a failure -- checking it now" in caplog.text


async def test_bluetooth_only_tank_check_recovers_after_a_failure(hass):
    entry = MockConfigEntry(domain=DOMAIN, data={})
    entry.add_to_hass(hass)
    coordinator = MobiusDeviceCoordinator(
        hass, entry, _make_registry(hass), PUMP_SERIAL, PAN_ID, bluetooth_only=True, on_demand=True,
    )
    entry.runtime_data = MobiusRuntimeData(coordinators={PUMP_SERIAL: coordinator}, on_demand=True)
    conn = coordinator.direct_connection
    await _failed_check(hass, coordinator, conn)
    coordinator.async_request_refresh = AsyncMock()
    with _advertised(1, conn):
        await _tank_check(hass, entry)
    coordinator.async_request_refresh.assert_awaited_once()


async def test_tank_check_ignores_an_advertisement_from_before_the_failure(hass):
    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    await _failed_check(hass, coordinator, conn)
    coordinator.async_request_refresh = AsyncMock()
    with _advertised(-1, conn):
        await _tank_check(hass, entry)
    coordinator.async_request_refresh.assert_not_awaited()
    assert conn.recheck_wanted is True


async def test_tank_check_after_a_failed_recovery_check_does_not_loop(hass):
    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    await _failed_check(hass, coordinator, conn)
    with _advertised(1, conn), _patched_link(conn, make_device=_make_fake_pump_device):
        conn._resolve_current_ble_device.return_value = None  # gone again when connected to
        await _tank_check(hass, entry)  # the recovery check runs and fails
        assert coordinator.last_update_success is False and conn.recheck_wanted is False
        coordinator.async_request_refresh = AsyncMock()
        await _tank_check(hass, entry)
    coordinator.async_request_refresh.assert_not_awaited()
    await coordinator.async_shutdown()  # the refresh debouncer's cooldown timer


async def test_tank_check_without_a_failure_checks_nothing(hass):
    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    conn.recheck_since = 0.0
    coordinator.async_request_refresh = AsyncMock()
    with _advertised(1, conn):
        await _tank_check(hass, entry)
    coordinator.async_request_refresh.assert_not_awaited()


# The clock decides on fresh readings only
# --------------------------------------------------------------------------

async def _drifting_clock_entry(hass):
    from tests.test_init import _clock_entry

    await hass.config.async_set_time_zone("Europe/Lisbon")
    entry, device = _clock_entry(hass, {"clock_drift": 125, "olson_tz": "Europe/Lisbon"}, on_demand=True)
    return entry, device, entry.runtime_data.coordinators[PUMP_SERIAL]


async def test_each_reading_is_used_once(hass):
    from custom_components.mobius import _async_check_tank_time

    entry, device, coordinator = await _drifting_clock_entry(hass)
    coordinator.read_count = 1
    await _async_check_tank_time(hass, entry)
    assert device.set_time_to_now.await_count == 1
    entry.runtime_data.last_time_sync = None  # cooldown over
    await _async_check_tank_time(hass, entry)
    assert device.set_time_to_now.await_count == 1
    coordinator.read_count = 2
    await _async_check_tank_time(hass, entry)
    assert device.set_time_to_now.await_count == 2


async def test_reading_from_the_cooldown_is_not_used_later(hass):
    import time

    from custom_components.mobius import _async_check_tank_time

    entry, device, coordinator = await _drifting_clock_entry(hass)
    coordinator.read_count = 1
    entry.runtime_data.last_time_sync = time.monotonic()
    await _async_check_tank_time(hass, entry)
    entry.runtime_data.last_time_sync = None
    await _async_check_tank_time(hass, entry)
    device.set_time_to_now.assert_not_awaited()


async def test_hourly_check_corrects_the_clock_on_the_same_connection(hass):
    import dataclasses
    import time

    from custom_components.mobius import _async_check_tank_time

    def _drifting_pump():
        device = _make_fake_pump_device()
        poll = device.get_full_poll_batch.return_value
        device.get_full_poll_batch.return_value = dataclasses.replace(
            poll, metadata=dataclasses.replace(poll.metadata, epoch=int(time.time()) - 600),
        )
        device.set_time_to_now = AsyncMock()
        return device

    entry, _device_id, coordinator, conn = await _on_demand_pump(hass)
    # Wired as in async_setup_entry.
    entry.async_on_unload(
        coordinator.async_add_listener(lambda: hass.async_create_task(_async_check_tank_time(hass, entry)))
    )
    with _patched_link(conn, make_device=_drifting_pump) as devices:
        await coordinator.async_refresh()
        await hass.async_block_till_done()  # the listener's clock check
    devices[0].set_time_to_now.assert_awaited_once()
    assert len(devices) == 1
