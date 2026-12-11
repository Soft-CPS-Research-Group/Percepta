# --- Standard Library Imports ---
from typing import Callable

# --- Internal Framework Imports ---
from app.core.data_ingestion.telemetry_system_launcher_base import (
    TelemetrySystemComponents,
    TelemetrySystemLauncherBase
)
from app.core.utils.environment_placeholder import replace_environment_in
from app.core.utils.logger import LoggingUtils
from app.extension.telemetry_systems.icharging.ic_endpoint_builder import ICEndpointBuilder
from app.extension.telemetry_systems.icharging.ic_telemetry_adapter import ICTelemetryAdapter


class ICTelemetryLauncher(TelemetrySystemLauncherBase):
    """Launcher of the i-charging Telemetry System (charging sessions over RabbitMQ).

    For each environment, it returns the i-charging Adapter and the RabbitMQ Input Handler, which listens to the fanout
    exchange of the installation (named as the environment). If the topology has a 'runtime_request', it also sends the
    request that makes i-charging start sending data, at the frequency of the instance, before returning
    (see `_send_runtime_request`).
    """

    _LOG_PREFIX: str = "IC Telemetry Launcher |"

    async def launch(
        self,
        telemetry_system_id: str,
        connection_configuration: dict,
        environment_name: str,
        environment_specs: dict,
        source_mapping: dict,
        settings: dict,
        callback: Callable,
        logger: LoggingUtils
    ) -> TelemetrySystemComponents:
        """Prepares the i-charging Adapter and Input Handler for one environment.

        Expected `connection_configuration` Data Structure:
        ---------------------------------------------------
        {
            "protocol_id": "AsyncRabbitMQ",
            "connection_info": {
                "connection": {"host": "193.136.62.78", "port": 5673, "vhost": "/", "heartbeat": 660,
                               "auth": {"username": "user", "password": "secret"}},
                "topology": {
                    "ingestion": {                  # What to listen to ('{environment}' is the installation, as it is)
                        "exchanges": [{
                            "exchange_name": "{environment}",
                            "exchange_properties": {"exchange_type": "fanout", "durable": True, "passive": True},
                            "queues": [{
                                "queue_name": "percepta_local_icharging_{environment}",
                                "routing_key": "",
                                "consume_properties": {"no_ack": True},
                                "queue_properties": {"durable": False, "exclusive": True, "auto_delete": True}
                            }]
                        }]
                    },
                    "runtime_request": {
                        "exchanges": [{
                            "exchange_name": "",    # The default exchange
                            "routing_key": "RPC",
                            "message_properties": {"expiration": 10},
                            "rpc_properties": {"enabled": True, "timeout_ms": 60000, "reply_to": {...}}
                        }]
                    }
                }
            }
        }

        Expected `source_mapping` Data Structure:
        -----------------------------------------
        {
            "evc01_power_in_total": {"match_key": "AC000001_1", "source_measurement_unit": "kW"}
        }

        The 'runtime' request, {"type": "runtime", "value": {"installations": [environment], "frequency": seconds}},
        tells i-charging to start sending the data of the installation and how often to send it. It is sent once,
        when the environment is launched using the frequency of the instance. The frequency is set for the whole
        installation, not just for Percepta: any other client that consumes the same exchange will also receive the
        data at this frequency. If it fails, a warning is logged and the launch continues, but
        i-charging may not send any data.

        Args:
            telemetry_system_id (str): Id of the Telemetry System.
            connection_configuration (dict): How to connect to RabbitMQ, as detailed above.
            environment_name (str): Name of the environment, which is also the name of the installation.
            environment_specs (dict): Schema of the environment, with only the parameters handled by this system.
            source_mapping (dict): Source mapping of this Telemetry System for this environment.
            settings (dict): Instance settings ("timezone" and "frequency_seconds").
            callback (Callable): Function the Input Handler calls with each message it receives.
            logger (LoggingUtils): Logger of the environment.

        Returns:
            TelemetrySystemComponents: The Adapter and the Input Handler (not started).

        Raises:
            ValueError: If the connection, the topology or the source mapping is missing or invalid.
        """
        connection_info = connection_configuration.get("connection_info")
        protocol_id = connection_configuration.get("protocol_id")

        if not isinstance(connection_info, dict):
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info' is missing for "
                f"telemetry system '{telemetry_system_id}'."
            )

        connection = connection_info.get("connection")
        if not isinstance(connection, dict):
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info.connection' is missing for "
                f"telemetry system '{telemetry_system_id}'."
            )

        topology = connection_info.get("topology")
        ingestion_topology = topology.get("ingestion") if isinstance(topology, dict) else None
        if not isinstance(ingestion_topology, dict):
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info.topology.ingestion' is missing for "
                f"telemetry system '{telemetry_system_id}'."
            )

        runtime_topology = topology.get("runtime_request")
        if runtime_topology is not None and not isinstance(runtime_topology, dict):
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info.topology.runtime_request' must be a dictionary "
                f"for telemetry system '{telemetry_system_id}'."
            )

        if not isinstance(source_mapping, dict) or not source_mapping:
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: missing or empty source mapping "
                f"for environment '{environment_name}'."
            )

        timezone = settings.get("timezone", "UTC")

        adapter = ICTelemetryAdapter(
            environment=environment_name,
            environment_specs=environment_specs,
            source_mapping_rules=source_mapping,
            logger=logger,
            timezone=timezone
        )

        endpoint_builder = ICEndpointBuilder(
            base_topology_template=ingestion_topology,
            environment_name=environment_name,
            environment_specs=environment_specs,
            source_mapping_rules=source_mapping,
            logger=logger,
            timezone=timezone
        )
        resolved_topology = await endpoint_builder.build_endpoints()

        input_handler = await self._input_launcher.build_input_handler(
            handler_type=protocol_id,
            topology_setup=resolved_topology,
            callback=callback,
            server_configurations=connection,
            logger=logger
        )

        if runtime_topology is not None:
            await self._send_runtime_request(
                protocol_id, runtime_topology, connection, environment_name, settings, logger)

        return TelemetrySystemComponents(adapter=adapter, input_handler=input_handler)

    async def _send_runtime_request(
        self,
        protocol_id: str,
        runtime_topology: dict,
        connection: dict,
        environment_name: str,
        settings: dict,
        logger: LoggingUtils
    ) -> None:
        """Sends the 'runtime' request to i-charging and logs its response. Never raises: a failure is a warning.

        The request is sent with an Output Handler (and its RPC listener) that lives only for this request.

        Args:
            protocol_id (str): Type of the Output Handler (e.g., "AsyncRabbitMQ").
            runtime_topology (dict): 'topology.runtime_request' of the configuration, with '{environment}' still in it.
            connection (dict): How to connect to the broker.
            environment_name (str): Name of the environment (the installation).
            settings (dict): Instance settings, with the "frequency_seconds" to request.
            logger (LoggingUtils): Logger of the environment.
        """
        output_handler = rpc_listener = None
        try:
            frequency = int(settings["frequency_seconds"])
            request = {"type": "runtime", "value": {"installations": [environment_name], "frequency": frequency}}

            output_handler, rpc_listener = await self._output_launcher.build_output_handler(
                handler_type=protocol_id,
                topology_setup=replace_environment_in(runtime_topology, environment_name),
                server_configurations=connection,
                logger=logger
            )
            if rpc_listener:
                await rpc_listener.start()

            logger.info(f"{self._LOG_PREFIX} Sending the runtime request to i-charging: {request}")
            for response in ((await output_handler.send(request)) or {}).values():
                if response.get("status") == 408:
                    logger.warning(f"{self._LOG_PREFIX} i-charging did not answer the runtime request (timeout).")
                else:
                    logger.info(f"{self._LOG_PREFIX} Response to the runtime request: {response.get('payload')}")
        except Exception as error:  # noqa: BLE001 - the data arrives without it, so it is only a warning
            logger.warning(f"{self._LOG_PREFIX} The runtime request failed ({type(error).__name__}: {error}). Continuing without it.")
        finally:
            for handler in (rpc_listener, output_handler):
                if handler is not None:
                    try:
                        await handler.stop()
                    except Exception:  # noqa: BLE001
                        pass
