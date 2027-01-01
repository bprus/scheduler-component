"""A timeslot that is due at the moment the workday sensor updates must still run.

Real event loop: the sensor update and the timeslot's timer become due in the same loop
iteration, the sensor first.
"""

import asyncio
import datetime
import time
from types import MethodType, SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

import homeassistant.util.dt as dt_util
from homeassistant.core import SupportsResponse, callback
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.event import async_track_point_in_utc_time

from custom_components.scheduler import SchedulerCoordinator, const
from custom_components.scheduler.timer import TimerHandler


def make_coordinator(hass):
    c = SimpleNamespace(
        hass=hass,
        _workday_tracker=None,
        _workday_timer=None,
        _workday_cache_lock=asyncio.Lock(),
        workday_cache={},
    )
    for name in (
        "async_reset_workday_timer",
        "async_init_workday_sensor",
        "async_update_workday_cache",
    ):
        if hasattr(SchedulerCoordinator, name):
            setattr(c, name, MethodType(getattr(SchedulerCoordinator, name), c))
    return c


@pytest.mark.parametrize("expected_lingering_timers", [True])
@pytest.mark.parametrize("check_date_in_executor", [True, False], ids=["executor", "callback"])
async def test_slot_due_when_workday_sensor_updates(hass, check_date_in_executor, expected_lingering_timers):
    def check_date(_call):
        return {const.WORKDAY_ENTITY: {"workday": True}}

    hass.services.async_register(
        "workday",
        "check_date",
        check_date if check_date_in_executor else callback(check_date),
        supports_response=SupportsResponse.ONLY,
    )
    hass.states.async_set(const.WORKDAY_ENTITY, "on", {"update": 0})
    coordinator = make_coordinator(hass)
    hass.data[const.DOMAIN] = {"coordinator": coordinator}
    await coordinator.async_init_workday_sensor()
    await hass.async_block_till_done()

    T = (dt_util.now() + datetime.timedelta(seconds=2)).replace(microsecond=0)
    fmt = "%H:%M:%S"
    with patch.object(TimerHandler, "async_reload_data", AsyncMock()):
        th = TimerHandler(hass, "abc")
    th._weekdays = [const.DAY_TYPE_WORKDAY]
    th._start_date = None
    th._end_date = None
    th._timeslots = [
        {"start": T.strftime(fmt), "stop": (T + datetime.timedelta(hours=1)).strftime(fmt)},
        {
            "start": (T + datetime.timedelta(hours=1)).strftime(fmt),
            "stop": (T + datetime.timedelta(hours=2)).strftime(fmt),
        },
    ]
    finished = []

    @callback
    def on_finished(schedule_id):
        finished.append(th.current_slot)

    async_dispatcher_connect(hass, const.EVENT_TIMER_FINISHED, on_finished)
    await th.async_start_timer()
    assert th._next_trigger == T

    @callback
    def stall(_now):
        # keep the loop busy past T, so both handles below are due in the same iteration
        time.sleep(0.02)

    @callback
    def sensor_update(_now):
        hass.states.async_set(const.WORKDAY_ENTITY, "on", {"update": 1})

    utc_t = dt_util.as_utc(T)
    async_track_point_in_utc_time(hass, stall, utc_t - datetime.timedelta(milliseconds=10))
    async_track_point_in_utc_time(hass, sensor_update, utc_t - datetime.timedelta(microseconds=100))
    await asyncio.sleep((T - dt_util.now()).total_seconds() + 0.5)
    await hass.async_block_till_done()

    next_trigger = th._next_trigger
    await th.async_unload()
    if coordinator._workday_tracker:
        coordinator._workday_tracker()
    if coordinator._workday_timer:
        coordinator._workday_timer()
    assert finished == [0], f"slot 0 not executed; next trigger moved to {next_trigger}"
