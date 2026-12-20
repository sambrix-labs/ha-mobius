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

from custom_components.mobius import _is_on_demand
from custom_components.mobius.const import (
    CONF_DEVICES, CONF_SERIAL, CONNECT_TIMEOUT, DOMAIN, POLL_INTERVAL, RECOVERY_CHECK_REASON,
)
from custom_components.mobius.coordinator import (
    ConnectFailed, DeviceNotAdvertising, MobiusConnectionManager, MobiusDeviceCoordinator,
)
from tests.test_coordinator import PAN_ID, PUMP_SERIAL, _make_registry
from tests.test_number import _pump_entry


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
    async with manager.hold("hourly check"):
        pass
    assert manager.recheck_wanted is False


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
