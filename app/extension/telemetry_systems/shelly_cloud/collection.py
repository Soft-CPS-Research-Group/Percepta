"""Dedicated collection-only launcher for one asynchronously updated Shelly EM."""
import asyncio

from app.core.data_processing.data_processing_launcher import DataProcessingLauncher
from app.core.data_processing.data_processing_service import DataProcessingService
from app.core.data_processing.data_issue_handling.data_issue_handling_approaches_launcher import (
    DataIssueHandlingApproachesLauncher,
)
from app.core.input_handlers.input_handlers_launcher import InputHandlersLauncher
from app.core.launchers.application_launchers.until_rec_bridge_application_launcher import (
    UntilRECBridgeApplicationLauncher,
)
from app.core.output_handlers.output_handlers_launcher import OutputHandlersLauncher
from app.core.utils.time_utils import parse_timestamp


class MinuteProcessing(DataProcessingService):
    """Emit each complete source minute once, even when several arrive together."""
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._sent = None
        self._send_lock = asyncio.Lock()

    async def receive_message(self, envelope):
        periods = {}
        for entity, data in (self._read_payload(envelope) or {}).items():
            for key, param in data["parameters"].items():
                for point in param["values"]:
                    stamp = point["timestamp"]
                    end = parse_timestamp(stamp)
                    if end.second or int(end.timestamp()) % 60 or type(point.get("generated")) is not bool:
                        raise ValueError("Expected complete, labelled Shelly Cloud minutes")
                    item = periods.setdefault(end, {}).setdefault(entity, {
                        "entity_type_id": data["entity_type_id"], "timestamp": stamp, "parameters": {},
                    })
                    item["parameters"][key] = {
                        "parameter_type_id": param["parameter_type_id"],
                        "generated": point["generated"],
                        "values": [{"timestamp": stamp, "value": point["value"]}],
                    }
        async with self._send_lock:
            for end in sorted(periods):
                if self._sent is not None and end <= self._sent:
                    continue
                message = self._process(periods[end], end)
                if message:
                    await self._output_handler.send(message)
                    self._sent = end


class MinuteLauncher(DataProcessingLauncher):
    async def launch_environment(self, environment_name, environment, next_container_receiver=None, logger=None):
        logger = logger or self._logger
        output = await self._build_output_handler(environment_name, next_container_receiver, logger)
        self._output_handlers.append(output)
        listener = None
        try:
            service = MinuteProcessing(
                self._approaches_launcher.build_approaches(
                    self._approach_ids, environment, self._frequency_seconds, logger),
                self._combination_logic_class(environment, self._settings, logger),
                self._derivation_logic_class(environment, self._settings, logger),
                output, self._settings, logger,
            )
            listener = await self._build_input_handler(environment_name, service.receive_message, logger)
            self._input_handlers.append(listener)
            await listener.start()
            return listener, listener.on_message if self._is_local(self._input_config) else None
        except Exception:
            await self._stop_environment(None, listener, output, logger)
            raise


class ShellyCollectionLauncher(UntilRECBridgeApplicationLauncher):
    def _create_containers(self, environment_name):
        env = self._environments[environment_name]
        if (set(env.get("telemetry_systems", {})) != {"shelly_cloud"}
                or env.get("target_systems") or env.get("ml_model_id") or env.get("rec")
                or any(entity.get("actuators") for entity in env["entities"].values())):
            raise ValueError("Shelly interval collection requires a private read-only meter")
        containers = super()._create_containers(environment_name)
        logger = self._container_loggers["data_processing"]
        containers["data_processing"].launcher = MinuteLauncher(
            instance_configuration=self._instance_configuration,
            input_launcher=InputHandlersLauncher(logger), output_launcher=OutputHandlersLauncher(logger),
            approaches_launcher=DataIssueHandlingApproachesLauncher(logger), logger=logger,
        )
        return containers
