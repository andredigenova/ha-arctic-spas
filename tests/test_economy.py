"""Direct economy controls, with HA services and simulated native replies."""
from datetime import datetime, timedelta
from unittest.mock import patch

import aiomqtt
from homeassistant.exceptions import HomeAssistantError
from homeassistant.util import dt as dt_util
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry, async_fire_time_changed

from custom_components.arctic_spas import native_protocol
from custom_components.arctic_spas.const import (
    CONF_LOCAL_HOST, CONF_LOCAL_TRANSPORT, CONF_MODE, DOMAIN, ConnectionMode, LocalTransport,
)
from custom_components.arctic_spas.local_mqtt_client import ArcticSpaLocalMqttClient
from custom_components.arctic_spas.websocket_client import ArcticSpaWebSocketClient

HEAT = "select.tub_heat_now"
PEAK = "switch.tub_peak_heating"
MID = "switch.tub_mid_peak_heating"


class Spa:
    """Record every write, including any unintended schedule changes."""

    def __init__(self, hass):
        self.hass = hass
        self.settings = {
            "PeakHeater": 0, "MidPeakHeater": 0, "TSP": 102, "PeakOzone": 0,
            "MidPeakFilter": 1, "Mode2": 3, "EndMode2": 44, "Mon": True,
        }
        self.writes = []
        self.offline = False
        self.ignore = False

    async def select(self, option):
        await self.hass.services.async_call(
            "select", "select_option", {"entity_id": HEAT, "option": option}, blocking=True
        )
        await self.hass.async_block_till_done()

    def publish(self):
        self.client._handle_topic("sett", self.settings)

    async def send(self, payload):
        if self.offline:
            raise aiomqtt.MqttError("offline")
        if payload != {"query": 0}:
            self.writes.append(payload)
            if not self.ignore:
                self.settings.update(payload)
        self.publish()

    async def advance(self, when):
        with patch.object(dt_util, "utcnow", return_value=when):
            async_fire_time_changed(self.hass, when)
            await self.hass.async_block_till_done()


@pytest.fixture
async def spa(hass, enable_custom_integrations, request):
    transport = getattr(request, "param", LocalTransport.MQTT)
    tub = Spa(hass)
    tub.entry = MockConfigEntry(
        domain=DOMAIN, title="Tub", version=3,
        data={CONF_MODE: ConnectionMode.DIRECT, CONF_LOCAL_HOST: "192.168.1.100",
              CONF_LOCAL_TRANSPORT: transport},
    )
    tub.entry.add_to_hass(hass)

    async def start(client, on_update):
        tub.client = client
        client._on_update = on_update
        client._send_command = tub.send
        tub.publish()
        client._handle_topic("live", {"Econ": 1, "STemp": 99})

    cls = ArcticSpaWebSocketClient if transport == LocalTransport.WS else ArcticSpaLocalMqttClient
    with patch.object(cls, "start", start):
        assert await hass.config_entries.async_setup(tub.entry.entry_id)
        await hass.async_block_till_done()
        yield tub
        await hass.config_entries.async_unload(tub.entry.entry_id)


@pytest.mark.parametrize("spa", [LocalTransport.MQTT, LocalTransport.WS], indirect=True)
async def test_heat_and_expire(hass, spa):
    before = spa.settings.copy()
    assert hass.states.get(HEAT).state == "Follow schedule"
    await spa.select("2 hours")
    active = hass.states.get(HEAT)
    assert active.state == "2 hours"
    assert hass.states.get(PEAK).state == hass.states.get(MID).state == "unavailable"
    assert hass.states.get("binary_sensor.tub_economy_mode").state == "on"
    assert spa.writes == [{"PeakHeater": 1, "MidPeakHeater": 1}]
    until = datetime.fromisoformat(active.attributes["ends_at"])
    await spa.advance(until - timedelta(minutes=1))
    assert len(spa.writes) == 1
    await spa.advance(until)
    assert spa.writes[-1] == {"PeakHeater": 0, "MidPeakHeater": 0}
    assert spa.settings == before
    assert hass.states.get(HEAT).state == "Follow schedule"
    assert hass.states.get(PEAK).state == hass.states.get(MID).state == "off"


async def test_extend_reload_and_follow_schedule(hass, spa):
    # A change since the last push must be read before taking the snapshot.
    spa.settings["PeakHeater"] = 1
    await spa.select("1 hour")
    await spa.select("4 hours")
    assert spa.writes == [{"MidPeakHeater": 1}]
    ends = hass.states.get(HEAT).attributes["ends_at"]
    await hass.config_entries.async_reload(spa.entry.entry_id)
    await hass.async_block_till_done()
    assert hass.states.get(HEAT).state == "4 hours"
    assert hass.states.get(HEAT).attributes["ends_at"] == ends
    await spa.advance(dt_util.utcnow() + timedelta(hours=2))
    assert len(spa.writes) == 1
    spa.settings.update({"Mon": False, "TSP": 99, "PeakHeater": 0})
    await spa.select("Follow schedule")
    assert spa.writes == [{"MidPeakHeater": 1}, {"MidPeakHeater": 0}]
    assert not spa.settings["Mon"] and spa.settings["TSP"] == 99
    await spa.advance(dt_util.utcnow() + timedelta(hours=5))
    assert len(spa.writes) == 2


async def test_expiry_retries_after_failed_restore(hass, spa):
    await spa.select("1 hour")
    until = datetime.fromisoformat(hass.states.get(HEAT).attributes["ends_at"])
    spa.offline = True
    await spa.advance(until)
    assert hass.states.get(HEAT).attributes["restore_pending"] is True
    spa.offline = False
    await spa.advance(until + timedelta(minutes=1))
    assert spa.writes[-1] == {"PeakHeater": 0, "MidPeakHeater": 0}
    assert hass.states.get(HEAT).state == "Follow schedule"


async def test_overdue_on_reload(hass, spa, hass_storage):
    await spa.select("1 hour")
    assert await hass.config_entries.async_unload(spa.entry.entry_id)
    key = f"{DOMAIN}.{spa.entry.entry_id}.heat_now"
    hass_storage[key]["data"]["until"] = (dt_util.utcnow() - timedelta(hours=1)).isoformat()
    assert await hass.config_entries.async_setup(spa.entry.entry_id)
    await hass.async_block_till_done()
    assert spa.writes[-1] == {"PeakHeater": 0, "MidPeakHeater": 0}
    assert key not in hass_storage


async def test_switches_are_independent(hass, spa):
    for service, entity in [("turn_on", PEAK), ("turn_on", MID), ("turn_off", PEAK)]:
        await hass.services.async_call("switch", service, {"entity_id": entity}, blocking=True)
    assert spa.writes == [{"PeakHeater": 1}, {"MidPeakHeater": 1}, {"PeakHeater": 0}]
    assert hass.states.get(PEAK).state == "off"
    assert hass.states.get(MID).state == "on"


async def test_missing_or_invalid_permission(hass, spa):
    spa.settings.pop("MidPeakHeater")
    with pytest.raises(HomeAssistantError, match="did not report"):
        await spa.select("1 hour")
    assert spa.writes == []
    spa.settings["MidPeakHeater"] = "0"
    spa.publish()
    assert hass.states.get(HEAT).state == "unavailable"
    spa.settings["MidPeakHeater"] = 0
    spa.publish()
    assert hass.states.get(HEAT).state == "Follow schedule"


async def test_unconfirmed_write(hass, spa, monkeypatch):
    monkeypatch.setattr(native_protocol, "_SETTINGS_TIMEOUT", 0.05)
    spa.ignore = True
    with pytest.raises(HomeAssistantError, match="did not confirm"):
        await spa.select("1 hour")
    await spa.advance(dt_util.utcnow() + timedelta(seconds=2))
    assert hass.states.get(HEAT).state == "Follow schedule"
    assert spa.writes == [{"PeakHeater": 1, "MidPeakHeater": 1}]


async def test_discover_late_settings(hass, spa):
    spa.settings = {}
    await hass.config_entries.async_reload(spa.entry.entry_id)
    await hass.async_block_till_done()
    assert hass.states.get(HEAT) is None or hass.states.get(HEAT).state == "unavailable"
    spa.settings.update({"PeakHeater": 1, "MidPeakHeater": 0})
    spa.publish()
    await hass.async_block_till_done()
    assert hass.states.get(HEAT).state == "Follow schedule"
    assert hass.states.get(MID).state == "off"


async def test_no_fresh_snapshot_no_write(spa, monkeypatch):
    """A stale cached schedule must never be used for an override."""
    monkeypatch.setattr(native_protocol, "_SETTINGS_TIMEOUT", 0.05)
    monkeypatch.setattr(spa, "publish", lambda: None)
    with pytest.raises(HomeAssistantError, match="Timed out reading"):
        await spa.select("1 hour")
    assert not spa.writes


async def test_lost_reply_after_write_rolls_back(hass, spa):
    async def lose_reply(payload):
        if payload.get("PeakHeater") == 1:
            spa.settings.update(payload)
            raise aiomqtt.MqttError("lost reply")
        await spa.send(payload)

    spa.client._send_command = lose_reply
    with pytest.raises(HomeAssistantError, match="lost reply"):
        await spa.select("1 hour")
    await spa.advance(dt_util.utcnow() + timedelta(seconds=1))
    assert spa.writes == [{"PeakHeater": 0, "MidPeakHeater": 0}]
    assert hass.states.get(HEAT).state == "Follow schedule"


async def test_storage_failure_prevents_override(hass, spa):
    control = hass.data[DOMAIN][spa.entry.entry_id].economy
    with patch.object(control._store, "async_save", return_value=None):
        with pytest.raises(HomeAssistantError, match="Could not save"):
            await spa.select("1 hour")
    assert not spa.writes
    assert hass.states.get(HEAT).state == "Follow schedule"


async def test_heating_already_allowed(hass, spa):
    spa.settings.update({"PeakHeater": 1, "MidPeakHeater": 1})
    with pytest.raises(HomeAssistantError, match="already allowed"):
        await spa.select("1 hour")
    assert not spa.writes
    assert hass.states.get(HEAT).state == "Follow schedule"
