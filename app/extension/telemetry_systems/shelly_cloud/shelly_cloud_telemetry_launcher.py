"""Native Shelly Cloud telemetry extension for Percepta."""
import os

from app.core.data_ingestion.telemetry_system_launcher_base import (
    TelemetrySystemComponents, TelemetrySystemLauncherBase,
)
from .intervals import MinuteAdapter
from .shelly_cloud_endpoint_builder import ShellyCloudEndpointBuilder
from .shelly_cloud_input_handler import RequestGate, ShellyCloudInputHandler
from .shelly_cloud_telemetry_adapter import ShellyCloudTelemetryAdapter


class ShellyCloudTelemetryLauncher(TelemetrySystemLauncherBase):
    # SingleProcessApplicationLauncher creates one launcher per environment.
    _gate = RequestGate()

    async def launch(self, telemetry_system_id, connection_configuration, environment_name,
                     environment_specs, source_mapping, settings, callback, logger):
        if connection_configuration.get("protocol_id") != "AsyncHTTP":
            raise ValueError("Shelly Cloud requires AsyncHTTP")
        info = connection_configuration["connection_info"]
        host = info["connection"]["url"]
        key = info.get("credentials", {}).get("auth_key") or os.getenv("SHELLY_CLOUD_AUTH_KEY")
        if not isinstance(key, str) or not key.strip():
            raise ValueError("Missing Shelly Cloud authorization key")
        frequency = settings["frequency_seconds"]
        offset = info.get("offset_seconds", 0)
        if frequency != 60 or type(offset) is not int or not 0 <= offset < 60:
            raise ValueError("Use a 60-second polling period and an offset from 0 to 59 seconds")
        tz = settings.get("timezone", "UTC")
        builder = ShellyCloudEndpointBuilder(
            {"path": ShellyCloudEndpointBuilder.PATH}, environment_name,
            environment_specs, source_mapping, logger, tz
        )
        batches = await builder.build_endpoints()
        adapter_type = MinuteAdapter if info.get("distribute_intervals") is True else ShellyCloudTelemetryAdapter
        adapter = adapter_type(
            environment_name, environment_specs, source_mapping, logger, tz, int(frequency)
        )
        handler = ShellyCloudInputHandler(
            host=host, key=key.strip(), batches=batches, gate=self._gate,
            frequency=int(frequency), offset=offset, callback=callback, logger=logger
        )
        return TelemetrySystemComponents(adapter=adapter, input_handler=handler)
