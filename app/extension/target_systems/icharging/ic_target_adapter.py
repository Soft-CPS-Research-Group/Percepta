# --- Standard Library Imports ---
from typing import Any, Dict, List

# --- Internal Framework Imports ---
from app.core.decision_dispatching.target_system_adapter_base import MappedDecision
from app.core.utils.logger import LoggingUtils
from app.core.utils.unit_utils import build_converter
from app.extension.target_systems.energaize_target_adapter_base import EnergAIzeTargetAdapterBase
from app.extension.utils.labels import Label


class ICTargetAdapter(EnergAIzeTargetAdapterBase):
    """Adapter of the i-charging Target System.

    i-charging limits the power of a charger with a "setlimit" request, sent to the queue 'RPC'. There is one request for
    each actuator, in kW. The charger is the 'destination' of its actuator (the 'actuator_mapping' of the environment gives
    it) and has the form "<serialnumber>_<plug>", the same as the 'match_key' of its power in the telemetry
    (e.g., "AC000001_1").

    Only chargers are supported. i-charging cannot take a negative limit (a charger does not discharge), so a negative
    decision is not sent.
    """

    _LOG_PREFIX: str = "IC Target Adapter |"

    # The number of decimal places of the power that i-charging receives
    _POWER_DECIMAL_PLACES: int = 1

    def __init__(
        self,
        target_system_id: str,
        environment_name: str,
        environment: Dict[str, Any],
        logger: LoggingUtils
    ) -> None:
        """Initializes the Adapter.

        Args:
            target_system_id (str): Id of the Target System.
            environment_name (str): Name of the environment.
            environment (Dict[str, Any]): The environment, as returned by the Schema Storage.
            logger (LoggingUtils): Logger of the environment.

        Raises:
            ValueError: If a dependency is missing or invalid.
        """
        super().__init__(target_system_id, environment_name, environment, logger)

    def adapt_decisions(self, decisions: List[Dict[str, Any]]) -> List[MappedDecision]:
        """Builds one "setlimit" request for each actuator of the decisions.

        An actuator that cannot be mapped (its entity is not a charger, its value is not a valid power, or its destination
        is not "<serialnumber>_<plug>") is left out with a warning, so the other actuators are still sent.

        Expected Input Structure:
        -------------------------
        decisions = [
            {
                "id": "EVC01",
                "entity_type_id": "ev_charger",
                "actuators": {
                    "act_power_evc01": {
                        "actuator_type_id": "power_total", "value": 7.43,
                        "destination": "AC000001_1", "destination_measurement_unit": "kW"
                    }
                },
                "timestamp": "2026-12-11 11:15:00 +0000"
            }
        ]

        Expected Output Structure:
        --------------------------
        [
            MappedDecision(
                message={"type": "setlimit", "value": {"serialnumber": "AC000001", "plug": 1, "power": 7.4}},
                send_arguments={}
            )
        ]
        The 'plug' is a number, and the 'power' (kW) has one decimal place. The queue is the one of the topology of the
        Target System, so there is nothing to say in 'send_arguments'.

        Args:
            decisions (List[Dict[str, Any]]): The decisions directed at i-charging, as detailed above.

        Returns:
            List[MappedDecision]: The requests to send. Empty if no actuator could be mapped.
        """
        mapped_decisions: List[MappedDecision] = []
        for decision in decisions:
            entity_type_id = decision.get("entity_type_id")
            for actuator_id, actuator in decision.get("actuators", {}).items():
                try:
                    # Guard Clause 1: Checks that the entity is a charger, the only one i-charging supports.
                    if entity_type_id != Label.ELECTRIC_VEHICLE_CHARGER.value:
                        raise ValueError(f"i-charging has no actuation for the entity type {entity_type_id!r}")

                    # Guard Clause 2: Checks that the device is controlled in kW, the only unit i-charging accepts. The
                    # 'destination_measurement_unit' is mandatory.
                    unit = actuator.get("destination_measurement_unit")
                    if unit != "kW":
                        raise ValueError(f"i-charging only accepts 'destination_measurement_unit' kW, and it is {unit!r}")

                    # Guard Clause 3: Checks that the power is a number (a boolean is not).
                    power = actuator["value"]
                    if isinstance(power, bool) or not isinstance(power, (int, float)):
                        raise ValueError(f"the value must be a number, got {power!r}")

                    # Converts the power from the unit of the actuator to kW ('build_converter' raises a ValueError if
                    # the units cannot be converted into each other)
                    power_kw = float(build_converter(self._actuator_unit(actuator_id), unit)(power))

                    # Guard Clause 4: Checks that the power is not negative. i-charging limits what a charger takes, and it
                    # cannot be below zero.
                    if power_kw < 0:
                        raise ValueError(f"the power limit cannot be negative, got {power_kw} kW")

                    serialnumber, plug = self._read_destination(actuator.get("destination"))
                except (KeyError, TypeError, ValueError) as err:
                    self._logger.warning(
                        f"{self._LOG_PREFIX} Ignoring actuator '{actuator_id}' of entity '{decision.get('id')}' in "
                        f"environment '{self._environment_name}': {type(err).__name__}: {err}"
                    )
                    continue

                mapped_decisions.append(MappedDecision(message={
                    "type": "setlimit",
                    "value": {
                        "serialnumber": serialnumber,
                        "plug": plug,
                        "power": round(power_kw, self._POWER_DECIMAL_PLACES)
                    }
                }))

        return mapped_decisions

    @staticmethod
    def _read_destination(destination: Any) -> tuple:
        """Splits the destination of a charger, "<serialnumber>_<plug>", into its serial number and its plug.

        The plug is what follows the last underscore, so a serial number that has underscores is not a problem.

        Example: "AC000001_1" -> ("AC000001", 1)

        Args:
            destination (Any): The 'destination' of the actuator.

        Returns:
            tuple: The serial number (str) and the plug (int).

        Raises:
            ValueError: If the destination is not in the form "<serialnumber>_<plug>", with a plug that is a whole number.
        """
        text = str(destination).strip() if destination is not None else ""
        serialnumber, separator, plug = text.rpartition("_")
        if not separator or not serialnumber.strip() or not plug.strip().isdigit():
            raise ValueError(f"the destination must be '<serialnumber>_<plug>' (e.g., 'AC000001_1'), got {destination!r}")
        return serialnumber.strip(), int(plug)
