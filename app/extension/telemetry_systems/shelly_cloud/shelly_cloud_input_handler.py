"""Status-only polling. Never forward a Cloud exception, URL or response body to logs."""
import asyncio
import re
import time
from datetime import datetime, timezone

import aiohttp

from app.core.connectors.async_http_connector import AsyncHTTPConnector
from app.core.input_handlers.input_handler_base import InputHandlerBase
from app.core.utils.async_periodic_scheduler import AsyncPeriodicScheduler
from .shelly_cloud_endpoint_builder import ShellyCloudEndpointBuilder


class RequestGate:
    """One per launcher, shared by every environment using this account."""

    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_request = 0.0

    async def get_status(self, connector, key, batch):
        async with self.lock:
            await asyncio.sleep(max(0, self.next_request - time.monotonic()))
            try:
                response = await connector.request(
                    "POST", ShellyCloudEndpointBuilder.PATH,
                    params={"auth_key": key}, json=batch, timeout=5, allow_redirects=False,
                )
                async with response:
                    if response.status != 200:
                        return None
                    return await response.json(content_type=None)
            finally:
                # Also space failures, including HTTP 429. Retry on the next scheduled cycle.
                self.next_request = time.monotonic() + 1.1


class ShellyCloudInputHandler(InputHandlerBase):
    def __init__(self, *, host, key, batches, gate, frequency, offset, callback, logger):
        super().__init__(logger)
        host = host.rstrip("/")
        if not re.fullmatch(r"https://[a-z0-9-]+\.shelly\.cloud", host):
            raise ValueError("Use the HTTPS server URI from Shelly Cloud")
        self._connector = AsyncHTTPConnector({"url": host, "verify_ssl": True})
        self._key = key
        self._batches = batches
        self._gate = gate
        self._frequency = frequency
        self._offset = offset
        self._callback = callback
        self._scheduler = AsyncPeriodicScheduler(timezone.utc, logger)
        self._scheduler.create_job(frequency, self.poll)

    async def connect(self):
        await self._connector.connect()

    async def start(self):
        await self.connect()
        self._scheduler.start()

    async def stop(self):
        self._scheduler.stop()
        await self._connector.close()

    async def poll(self):
        # Poll at a fixed phase of the minute and label the completed period in UTC.
        boundary = int(time.time()) // self._frequency * self._frequency
        await asyncio.sleep(max(0, boundary + self._offset - time.time()))
        devices = {}
        for batch in self._batches:
            try:
                rows = await self._gate.get_status(self._connector, self._key, batch)
            except aiohttp.ClientResponseError as error:
                self._logger.warning(f"Shelly Cloud status unavailable (HTTP {error.status})")
                break
            except (aiohttp.ClientError, TimeoutError, ValueError, OSError):
                self._logger.warning("Shelly Cloud status request failed")
                continue
            if not isinstance(rows, list):
                self._logger.warning("Shelly Cloud returned an invalid status response")
                continue
            for row in rows:
                if not isinstance(row, dict) or not isinstance(row.get("id"), str):
                    continue
                device = row["id"].lower()
                if device not in batch["ids"] or row.get("online") != 1:
                    continue
                status = row.get("status")
                if isinstance(status, dict):
                    devices[device] = status
        if time.time() >= boundary + self._frequency:
            self._logger.warning("Shelly Cloud poll expired")
            return
        await self._callback({"slot": datetime.fromtimestamp(boundary, timezone.utc),
                              "devices": devices})
