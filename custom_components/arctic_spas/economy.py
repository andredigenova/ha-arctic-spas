"""Manage local heater permissions during the spa's economy periods."""
from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta
import logging
from typing import TYPE_CHECKING, Any

import aiohttp
import aiomqtt
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import async_track_point_in_utc_time
from homeassistant.helpers.storage import Store
from homeassistant.util import dt as dt_util

from .api import ArcticSpaApiError
from .const import DOMAIN
from .native_protocol import NativeProtocolMixin, economy_heaters

if TYPE_CHECKING:
    from .coordinator import ArcticSpaCoordinator

_LOGGER = logging.getLogger(__name__)
_RETRY_DELAY = timedelta(minutes=1)
_COMMAND_ERRORS = (ArcticSpaApiError, OSError, aiohttp.ClientError, aiomqtt.MqttError)


class EconomyControl:
    """Own the timer per Direct entry, even if the HA entity is disabled."""

    def __init__(
        self, coordinator: ArcticSpaCoordinator, client: NativeProtocolMixin, entry: ConfigEntry
    ) -> None:
        self._coordinator = coordinator
        self._client = client
        self._store = Store[dict[str, Any]](
            coordinator.hass, 1, f"{DOMAIN}.{entry.entry_id}.heat_now", atomic_writes=True
        )
        self._lock = asyncio.Lock()
        self._cancel_timer: Callable[[], None] | None = None
        self._stopped = False
        self._restore: dict[str, bool] = {}
        self.until: datetime | None = None
        self.hours = 0

    @property
    def heaters(self) -> dict[str, bool] | None:
        return economy_heaters(self._client.get_settings())

    @callback
    def async_when_supported(self, entry: ConfigEntry, add: Callable[[], None]) -> None:
        """Discover controls once, even if settings arrive after platform setup."""
        if self.heaters is not None:
            add()
            return

        @callback
        def discover() -> None:
            nonlocal unsubscribe
            if unsubscribe and self.heaters is not None:
                unsubscribe()
                unsubscribe = None
                add()

        unsubscribe: Callable[[], None] | None = self._coordinator.async_add_listener(discover)
        entry.async_on_unload(lambda: unsubscribe() if unsubscribe else None)

    async def async_start(self) -> None:
        """Resume a saved timer, including one that expired while HA was down."""
        if saved := await self._store.async_load():
            self._restore = saved["restore"]
            self.until = datetime.fromisoformat(saved["until"])
            self.hours = saved["hours"]
            if self.until <= dt_util.utcnow():
                await self._async_expire(self.until)
            else:
                self._schedule(self.until)

    @callback
    def async_stop(self) -> None:
        self._stopped = True
        if self._cancel_timer:
            self._cancel_timer()

    @callback
    def _schedule(self, when: datetime) -> None:
        if self._cancel_timer:
            self._cancel_timer()
        if not self._stopped:
            self._cancel_timer = async_track_point_in_utc_time(
                self._coordinator.hass, self._async_expire, when
            )

    async def _save(self, restore: dict[str, bool], hours: int) -> None:
        until = dt_util.utcnow() + timedelta(hours=hours)
        record = {"restore": restore, "hours": hours, "until": until.isoformat()}
        await self._store.async_save(record)
        # HA's Store can log a write error without raising it. Do not start an
        # override if the prior settings would be lost in a restart.
        if await self._store.async_load() != record:
            raise HomeAssistantError("Could not save the original economy settings")
        self._restore, self.hours, self.until = restore, hours, until
        if hours:
            self._schedule(until)

    async def async_set_heater(self, key: str, allowed: bool) -> None:
        """Change a persistent setting only when the timer does not own it."""
        async with self._lock:
            if self.until is not None:
                raise HomeAssistantError("End Heat now before changing economy settings")
            try:
                current = await self._client.read_economy_heaters()
                if current[key] != allowed:
                    await self._client.set_economy_heaters({key: allowed})
            except _COMMAND_ERRORS as err:
                raise HomeAssistantError(f"Could not change economy heating: {err}") from err

    async def async_set_hours(self, hours: int) -> None:
        """Start or extend from now. Zero requests immediate restoration."""
        async with self._lock:
            try:
                if not hours:
                    if self._restore:
                        await self._save(self._restore, 0)
                        await self._async_restore()
                    return

                current = await self._client.read_economy_heaters()
                disabled = {key: False for key, allowed in current.items() if not allowed}
                if not disabled and not self._restore:
                    raise HomeAssistantError("Heating is already allowed in both economy periods")

                # Save before sending. A lost reply does not mean a lost write.
                # Extending a timer must not replace the original permissions.
                await self._save(self._restore | disabled, hours)
                if disabled:
                    try:
                        await self._client.set_economy_heaters(dict.fromkeys(disabled, True))
                    except _COMMAND_ERRORS:
                        # A partial change must be rolled back, not left for hours.
                        await self._save(self._restore, 0)
                        self._schedule(dt_util.utcnow())
                        raise
            except _COMMAND_ERRORS as err:
                raise HomeAssistantError(f"Could not change economy heating: {err}") from err
            finally:
                self._coordinator.async_update_listeners()

    async def _async_expire(self, when: datetime) -> None:
        async with self._lock:
            if self._stopped or self.until is None or self.until > when:
                return
            try:
                await self._async_restore()
            except _COMMAND_ERRORS as err:
                _LOGGER.warning("Could not restore economy heating, retrying in 1 minute: %s", err)
            finally:
                self._coordinator.async_update_listeners()

    async def _async_restore(self) -> None:
        """Only revert permissions we changed, never replay a whole old schedule."""
        self.hours = 0
        try:
            current = await self._client.read_economy_heaters()
            changes = {k: v for k, v in self._restore.items() if current[k] != v}
            if changes:
                await self._client.set_economy_heaters(changes)
            await self._store.async_remove()
        except _COMMAND_ERRORS:
            self._schedule(dt_util.utcnow() + _RETRY_DELAY)
            raise
        if self._cancel_timer:
            self._cancel_timer()
            self._cancel_timer = None
        self._restore = {}
        self.until = None
        self.hours = 0
