# --- Standard Library Imports ---
from typing import Any, Dict, Optional

# --- Internal Framework Imports ---
from app.core.decision_dispatching.target_system_adapter_base import TargetSystemAdapterBase
from app.core.utils.logger import LoggingUtils


class EnergAIzeTargetAdapterBase(TargetSystemAdapterBase):
    """Base of the Target System Adapters of the EnergAIze use case.

    The decisions of EnergAIze are power setpoints, and the unit of each one is the 'measurement_unit' that the schema
    gives to its actuator. If the schema gives none, the setpoint is taken as being in kW, which is what EnergAIze
    produces. An Adapter converts the setpoint from that unit to the 'destination_measurement_unit' of the real device.

    This class gives the Adapters that unit (see `_actuator_unit`), and warns when the Adapter starts about the
    actuators that are not in kW, as Percepta cannot know in which unit the ML Model really gives its decisions: if it
    is not the one in the schema, the values sent to the real device are wrong.
    """

    _LOG_PREFIX: str = "EnergAIze Target Adapter |"

    # The unit of the value of an actuator whose schema does not give a 'measurement_unit'
    _DEFAULT_ACTUATOR_UNIT: str = "kW"

    def __init__(
        self,
        target_system_id: str,
        environment_name: str,
        environment: Dict[str, Any],
        logger: LoggingUtils
    ) -> None:
        """Initializes the Adapter and warns about the actuators that are not in kW.

        Args:
            target_system_id (str): Id of the Target System this Adapter translates for.
            environment_name (str): Name of the environment.
            environment (Dict[str, Any]): The environment, as returned by the Schema Storage.
            logger (LoggingUtils): Logger of the environment.

        Raises:
            ValueError: If a dependency is missing or invalid (see `TargetSystemAdapterBase`).
        """
        super().__init__(target_system_id, environment_name, environment, logger)

        self._warn_about_actuator_units()

    def _declared_actuator_unit(self, actuator_id: str) -> Optional[str]:
        """Gives the 'measurement_unit' that the schema says for an actuator, if it says one.

        Args:
            actuator_id (str): Id of the actuator.

        Returns:
            Optional[str]: The unit, e.g., "kW". None if the schema does not give one, or does not have the actuator.
        """
        for entity in (self._environment.get("entities") or {}).values():
            actuator = (entity.get("actuators") or {}).get(actuator_id)
            if actuator is not None:
                return actuator.get("measurement_unit") or None

        return None

    def _actuator_unit(self, actuator_id: str) -> str:
        """Gives the unit in which the value of an actuator is.

        Args:
            actuator_id (str): Id of the actuator.

        Returns:
            str: The 'measurement_unit' of the actuator in the schema, or kW if the schema does not give one (or does
                not have the actuator). Example: "kW"
        """
        return self._declared_actuator_unit(actuator_id) or self._DEFAULT_ACTUATOR_UNIT

    def _warn_about_actuator_units(self) -> None:
        """Warns, once, about the actuators of this Target System whose unit is not kW.

        An actuator with no unit in the schema is taken as being in kW without a warning, as it is the usual one.
        """
        mapping = (self._environment.get("target_systems") or {}).get(self._target_system_id) or {}
        for actuator_id in (mapping.get("actuator_mapping") or {}):
            unit = self._actuator_unit(actuator_id)

            if unit != self._DEFAULT_ACTUATOR_UNIT:
                self._logger.warning(
                    f"{self._LOG_PREFIX} The decisions of the actuator '{actuator_id}' of environment "
                    f"'{self._environment_name}' are taken as being in '{unit}' (its 'measurement_unit' in the "
                    f"schema). If the ML Model gives them in another unit, the values sent will be wrong."
                )
