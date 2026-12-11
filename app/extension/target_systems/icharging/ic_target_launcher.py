# --- Internal Framework Imports ---
from app.core.decision_dispatching.actuation_error_handling_logic_base import ActuationErrorHandlingLogicBase
from app.core.decision_dispatching.target_system_launcher_base import (
    TargetSystemComponents,
    TargetSystemLauncherBase
)
from app.core.utils.labels import OutputHandlerLabel
from app.core.utils.logger import LoggingUtils
from app.extension.target_systems.icharging.ic_actuation_error_handling_logic import ICActuationErrorHandlingLogic
from app.extension.target_systems.icharging.ic_target_adapter import ICTargetAdapter


class ICTargetLauncher(TargetSystemLauncherBase):
    """Launcher of the i-charging Target System.

    For each environment, it returns the i-charging Adapter, the RabbitMQ Output Handler that publishes the "setlimit"
    requests and the Actuation Error Handling Logic, which decides whether a failed sending is tried again. It is the
    one set in "actuation_error_handling_logic" of the system's configuration, if there is one; otherwise, the one of
    i-charging ('ICActuationErrorHandlingLogic': 3 attempts, 1 second apart).

    The API of i-charging does not say that a "setlimit" request is answered, so the logic does not look for errors in
    answers, only in the exceptions of the Output Handler (see 'ICActuationErrorHandlingLogic').
    """

    _LOG_PREFIX: str = "IC Target Launcher |"

    async def launch(
        self,
        target_system_id: str,
        target_system_configuration: dict,
        environment_name: str,
        environment: dict,
        logger: LoggingUtils
    ) -> TargetSystemComponents:
        """Prepares the i-charging Adapter, Output Handler and logic for one environment.

        Expected `target_system_configuration` Data Structure:
        ------------------------------------------------------
        {
            "path": "app.extension.target_systems.icharging.ic_target_launcher.ICTargetLauncher",
            "connection_configuration": {
                "protocol_id": "AsyncRabbitMQ",             # Output Handler type
                "connection_info": {
                    "connection": {
                        "host": "193.136.62.78", "port": 5673, "vhost": "/", "heartbeat": 660,
                        "auth": {"username": "dataprovider", "password": "secret"}
                    },
                    "topology": {
                        "actuation": {
                            "exchanges": [
                                {
                                    "exchange_name": "",                # The default exchange of the broker
                                    "routing_key": "RPC",               # The queue of the requests of i-charging
                                    "message_properties": {"expiration": 10}   # Seconds a request waits in the queue
                                }
                            ]
                        }
                    }
                }
            },
            "actuation_error_handling_logic": {             # (dict, optional) Default: ICActuationErrorHandlingLogic
                "path": "app.extension.target_systems.icharging.my_logic.MyLogic"
            }
        }

        Args:
            target_system_id (str): Id of the Target System.
            target_system_configuration (dict): The entry of the system, as detailed above.
            environment_name (str): Name of the environment (e.g., "i-charging headquarters 3Phase").
            environment (dict): The environment, as returned by the Schema Storage.
            logger (LoggingUtils): Logger of the environment, given to the Adapter, the Output Handler and the logic, so
                their logs show the environment.

        Returns:
            TargetSystemComponents: The Adapter, the Output Handler (already connected) and the Actuation Error
                Handling Logic.

        Raises:
            ValueError: If the configuration is invalid.
        """
        connection_configuration = target_system_configuration.get("connection_configuration")
        protocol_id = connection_configuration.get("protocol_id") if isinstance(connection_configuration, dict) else None
        connection_info = (
            connection_configuration.get("connection_info") if isinstance(connection_configuration, dict) else None
        )

        # Guard Clause 1: Checks that the protocol is RabbitMQ, which is how i-charging is reached.
        if protocol_id != OutputHandlerLabel.ASYNC_RABBITMQ.value:
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: the 'protocol_id' of Target System '{target_system_id}' must be "
                f"'{OutputHandlerLabel.ASYNC_RABBITMQ.value}', and it is {protocol_id!r}."
            )

        # Guard Clause 2: Checks that the connection exists.
        if not isinstance(connection_info, dict) or not isinstance(connection_info.get("connection"), dict):
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info.connection' is missing for Target System "
                f"'{target_system_id}'."
            )

        topology = connection_info.get("topology")
        actuation_topology = topology.get("actuation") if isinstance(topology, dict) else None
        exchanges = actuation_topology.get("exchanges") if isinstance(actuation_topology, dict) else None

        # Guard Clause 3: Checks that there is an exchange to publish to, with the routing key of the requests.
        if not isinstance(exchanges, list) or not exchanges or not isinstance(exchanges[0], dict) \
                or not isinstance(exchanges[0].get("exchange_name"), str) \
                or not isinstance(exchanges[0].get("routing_key"), str) or not exchanges[0]["routing_key"].strip():
            raise ValueError(
                f"{self._LOG_PREFIX} Launch error: 'connection_info.topology.actuation.exchanges' must be a list whose "
                f"first exchange has an 'exchange_name' (it can be \"\", the default exchange) and a 'routing_key' "
                f"(the queue of the requests) for Target System '{target_system_id}'."
            )

        adapter = ICTargetAdapter(
            target_system_id=target_system_id,
            environment_name=environment_name,
            environment=environment,
            logger=logger
        )

        error_handling_logic = self._build_logic(
            target_system_configuration, "actuation_error_handling_logic",
            ActuationErrorHandlingLogicBase, environment, logger
        ) or ICActuationErrorHandlingLogic(environment, logger)

        output_handler, _ = await self._output_launcher.build_output_handler(
            handler_type=protocol_id,
            topology_setup=actuation_topology,
            server_configurations=connection_info["connection"],
            logger=logger
        )

        return TargetSystemComponents(
            adapter=adapter, output_handler=output_handler, error_handling_logic=error_handling_logic
        )
