# --- Internal Framework Imports ---
from app.core.endpoint_builders.endpoint_builder_base import EndpointBuilderBase
from app.core.utils.environment_placeholder import replace_environment_in
from app.core.utils.logger import LoggingUtils


class ICEndpointBuilder(EndpointBuilderBase):
    """i-charging (IC) AMQP/RabbitMQ topology resolution strategy.

    i-charging publishes the data of an installation on a fanout exchange that has the name of the installation, which
    is the name of the environment. The name is used exactly as it is (it can have spaces, e.g.,
    "i-charging headquarters 3Phase"), unlike the other RabbitMQ Telemetry Systems, which turn the spaces into
    underscores.

    The builder only replaces '{environment}' in the exchange and queue names of the template. It sets no default
    values and validates nothing: the topology is validated by the launcher and by the Input Handler.
    """

    _LOG_PREFIX: str = "ICEndpointBuilder |"

    def __init__(
        self,
        base_topology_template: dict,
        environment_name: str,
        environment_specs: dict,
        source_mapping_rules: dict,
        logger: LoggingUtils,
        timezone: str
    ) -> None:
        """Initializes the i-charging AMQP topology builder.

        Expected `base_topology_template` Data Structure:
        -------------------------------------------------
        {
            "exchanges": [
                {
                    "exchange_name": "{environment}",           # The installation (the environment name, as it is)
                    "exchange_properties": {"exchange_type": "fanout", "durable": False, "passive": True},
                    "queues": [
                        {
                            "queue_name": "percepta_local_icharging_{environment}",
                            "routing_key": "",
                            "consume_properties": {"no_ack": True},
                            "queue_properties": {"durable": False, "exclusive": True, "auto_delete": True}
                        }
                    ]
                }
            ]
        }

        Args:
            base_topology_template (dict): Topology of the ingestion, with the 'exchanges' list.
            environment_name (str): Name of the environment (e.g., "i-charging headquarters 3Phase").
            environment_specs (dict): Schema of the environment.
            source_mapping_rules (dict): Source mapping of the i-charging for the environment (not used here).
            logger (LoggingUtils): Logger of the environment.
            timezone (str): Timezone of the instance.
        """
        super().__init__(
            base_topology_template=base_topology_template,
            environment_name=environment_name,
            environment_specs=environment_specs,
            source_mapping_rules=source_mapping_rules,
            logger=logger,
            timezone=timezone
        )

        # A copy with '{environment}' replaced by the name of the environment, with its spaces. The template is not changed.
        self._static_topology = replace_environment_in(self._base_template, self._environment_name)

        self._logger.debug(
            f"{self._LOG_PREFIX} Topology constructed for environment '{self._environment_name}' "
            f"with {len(self._static_topology.get('exchanges', []))} AMQP exchange binding(s)."
        )

    async def build_endpoints(self) -> dict:
        """Returns the topology of the environment, with '{environment}' replaced.

        Returns:
            dict: Topology ready for the AsyncRabbitMQInputHandler.
        """
        return self._static_topology
