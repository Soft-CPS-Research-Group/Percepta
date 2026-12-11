# --- Standard Library Imports ---
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

# --- Internal Framework Imports ---
from app.core.data_processing.data_derivation_logic_base import DataDerivationLogicBase
from app.core.utils.logger import LoggingUtils
from app.core.utils.unit_utils import convert
from app.core.utils.time_utils import format_timestamp
from app.extension.utils.labels import AggregationLabel, Label, ParamLabel
from app.extension.utils.quantities import is_power_twin, power_twin


class EnergAIzeDataDerivationLogic(DataDerivationLogicBase):
    """Data-Derivation Logic of the EnergAIze instance.

    It takes the message built by the Combination Logic and adds the two data that the EnergAIze algorithm needs
    and that no device measures directly. Both are worked out from POWER (kW), because power is what every Telemetry
    System can give (a Telemetry System that measures energy gets its power built here, see below):

        - "solar_generation"  -> the sum of the power produced by all the PV panels of the installation in the
                                 period (with only one panel, it is the value of that panel). The power of a PV panel is
                                 its parameter of type "power_out_total".
        - "non_shiftable_load" -> the power consumed by the installation that cannot be shifted in time, i.e., what
                                 is left of the consumption once the power exchanged with the grid, the solar
                                 generation and the power exchanged with the batteries are accounted for:

                                 grid_in + solar_generation - grid_out + battery_discharge - battery_charge

                                 where grid_in and grid_out are the "power_in_total" and "power_out_total" of the grid
                                 meters, and battery_charge and battery_discharge are the "power_in_total" and
                                 "power_out_total" of the batteries. It is never negative (measurement noise can make
                                 the balance slightly negative).

    A power that the installation does not have (e.g., the power of a battery that only reports its state of charge) is
    simply not in the calculation.

    It also builds the power parameters of the entities that are derived from energy. A power parameter that the
    environment declares as derived from energy parameters of the same entity (its 'measurement_unit' is one of power,
    e.g., "kW", and its 'derived_from' is the list of the ids of the energies, whose unit is one of energy, e.g.,
    "kWh") is not read from any Telemetry System: it is built here, from the 'original_values' and 'final_values' of the
    energy, as the same energy as power (the energy over the hours of the interval that each value covers, see
    app/extension/utils/quantities.py). With several energies (e.g., the total of a meter, from the energy of its three
    phases), the powers are added. It is put in the parameters of the entity, next to the energies, with the id, the
    type and the unit that the environment gives it, and its 'derived_from'. A power parameter that is not declared in
    the environment is not in the message. If none of its energies is in the message, the power is not built. A power
    parameter that is "necessary" has no effect: the Missing Data approach gives it an empty value, and it is replaced
    by the power built from the energy. These power parameters are built BEFORE the data above, so a Telemetry System
    that measures energy (e.g., the Shelly EM3) and one that measures power (e.g., i-charging) give the same result as
    long as the environment declares the power of the first.

    The derived data go in the key "derived_data" of the message. They are worked out from the 'final_values' of the
    parameters, so each one has a single list 'values' (and not 'original_values' and 'final_values'), whose items
    have the interval that they cover, followed by the other fields of the parameters of the entities. The rest of the
    message is not changed, except for the power parameters that are added to the entities.

    Expected Input Structure:
    -------------------------
    {
        "period_start": "2026-10-13 16:35:30 +0000",             # The start of the period
        "period_end": "2026-10-13 16:35:45 +0000",               # The end of the period
        "entities": {
            "PV01": {
                "entity_type_id": "pv_panel",
                "parameters": {
                    "pv01_power_out_total": {
                        "parameter_type_id": "power_out_total",
                        "original_values": [
                            {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 12.5}
                        ],
                        "final_values": [
                            {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 12.5}
                        ],
                        "measurement_unit": "kW",
                        "aggregation_method": "average",
                        "generated": False
                    }
                }
            },
            "GR01": {
                "entity_type_id": "grid_meter",
                "parameters": {
                    "gr01_power_in_total": {
                        "parameter_type_id": "power_in_total",
                        "final_values": [{"period_start": ..., "period_end": ..., "value": 42.0}],
                        "measurement_unit": "kW", "generated": False, ...
                    }
                }
            }
        }
    }

    Expected Output Structure:
    --------------------------
    {
        "period_start": "2026-10-13 16:35:30 +0000",
        "period_end": "2026-10-13 16:35:45 +0000",
        "entities": {...},                                              # As received, plus the power built from energy
        "derived_data": {
            "solar_generation": {
                "values": [
                    {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 12.5}
                ],
                "measurement_unit": "kW",
                "aggregation_method": "average",
                "generated": False                                      # True if any value used was synthesised or missing
            },
            "non_shiftable_load": {...}                                 # Same fields
        }
    }
    """

    _MEASUREMENT_UNIT: str = "kW"

    def __init__(self, environment: Dict[str, Any], settings: Dict[str, Any], logger: LoggingUtils) -> None:
        """Initializes the logic.

        Expected Input Structure:
        -------------------------
        environment = {
            "group": "group_1",
            "entities": {
                "PV01": {
                    "entity_type_id": "pv_panel",
                    "parameters": {
                        "33711": {
                            "parameter_type_id": "energy_out_total",
                            "measurement_unit": "kWh",
                            "temporal_behavior": {
                                "cumulative": True,
                                "periodicity": {"value": 5, "unit": "min"},
                                "aggregation_operation": "sum",
                                "frequency_harmonisation": {"fill_operation": "linear"}
                            },
                            "necessary": True
                        }
                    }
                }
            },
            ...                                 # The rest of the environment, as returned by the Schema Storage
        }
        settings = {
            "timezone": "UTC",                  # The timezone of the periods
            "frequency_seconds": 15,            # The length of a period, in seconds
            "grace_period_seconds": 2           # Wait after the end of a period before processing it
        }

        Args:
            environment (Dict[str, Any]): The environment this logic works for, as returned by the Schema Storage.
            settings (Dict[str, Any]): The settings of the Data Processing container. This logic needs
                'frequency_seconds', the length of the period.
            logger (LoggingUtils): Logger of the environment.

        Raises:
            ValueError: If the environment has no 'entities', or if 'frequency_seconds' is missing or not positive.
        """
        super().__init__(environment, settings, logger)

        # Guard Clause 1: Checks that the environment has the 'entities' dictionary.
        if not isinstance(environment.get("entities"), dict):
            raise ValueError("The environment must have an 'entities' dictionary.")

        # Guard Clause 2: Checks that 'frequency_seconds' is a positive number.
        frequency_seconds = settings.get("frequency_seconds")
        if isinstance(frequency_seconds, bool) or not isinstance(frequency_seconds, (int, float)) \
                or frequency_seconds <= 0:
            raise ValueError(f"'frequency_seconds' must be a positive number, and it is {frequency_seconds!r}.")

        self._frequency_seconds: float = frequency_seconds
        self._entities_schema: Dict[str, Any] = environment["entities"]
        self._validate_schema()

    @staticmethod
    def _power_twins(entity_schema: Any) -> Dict[str, List[str]]:
        """The power parameters of an entity of the environment, each one with the parameters it derives from.

        A parameter is a power parameter if its unit is of power and some parameter of its 'derived_from' is an energy
        parameter of the same entity (its unit is of energy). A derived parameter that is not like this (e.g., a state
        that an Adapter builds) is not one.

        Example: {"parameters": {"energy_in_l1": {"measurement_unit": "kWh", ...},
                                 "energy_in_l2": {"measurement_unit": "kWh", ...},
                                 "power_total": {"measurement_unit": "kW", "derived_from": ["energy_in_l1", "energy_in_l2"]}}}
                 -> {"power_total": ["energy_in_l1", "energy_in_l2"]}

        Args:
            entity_schema (Any): The entity, as it is in the environment (None if it is not there).

        Returns:
            Dict[str, List[str]]: For each id of a power parameter, its 'derived_from'.
        """
        parameters = entity_schema.get("parameters") if isinstance(entity_schema, dict) else None
        if not isinstance(parameters, dict):
            return {}
        twins: Dict[str, List[str]] = {}
        for parameter_id, parameter in parameters.items():
            sources = parameter.get("derived_from") if isinstance(parameter, dict) else None
            if isinstance(sources, list) and any(
                isinstance(source_id, str) and is_power_twin(parameter, parameters.get(source_id))
                for source_id in sources
            ):
                twins[parameter_id] = sources
        return twins

    def _validate_schema(self) -> None:
        """Checks the power parameters of the environment, so that a wrong schema stops the startup.

        All the parameters that a power parameter derives from (see `_power_twins`) must be energy parameters of the
        same entity. Otherwise, the power would be calculated from some of them and the others would be ignored,
        without anyone noticing.

        Raises:
            ValueError: With the entity and the parameter, if a power parameter derives from something that is not an
                energy parameter of its entity.
        """
        for entity_id, entity in self._entities_schema.items():
            for twin_id, sources in self._power_twins(entity).items():
                parameters = entity["parameters"]
                for source_id in sources:
                    if not (isinstance(source_id, str) and is_power_twin(parameters[twin_id], parameters.get(source_id))):
                        raise ValueError(
                            f"{self._LOG_PREFIX} Parameter '{twin_id}' of entity '{entity_id}': a power parameter "
                            f"derives only from energy parameters of its entity, and '{source_id}' is not one "
                            f"(its 'derived_from' is {sources!r})."
                        )

    def derive(self, message: Dict[str, Any], period_end: datetime) -> Dict[str, Any]:
        """Adds the derived data to the message of the period.

        Expected Input Structure:
        -------------------------
        message = {
            "period_start": "2026-10-13 16:35:30 +0000",
            "period_end": "2026-10-13 16:35:45 +0000",
            "entities": {
                "GR01": {"entity_type_id": "grid_meter", "parameters": {
                    "gr01_power_in_total": {"parameter_type_id": "power_in_total", "measurement_unit": "kW",
                                            "final_values": [{"period_start": ..., "period_end": ..., "value": 42.0}], "generated": False, ...}}},
                "PV01": {"entity_type_id": "pv_panel", "parameters": {
                    "pv01_power_out_total": {"parameter_type_id": "power_out_total", "measurement_unit": "kW",
                                             "final_values": [{"period_start": ..., "period_end": ..., "value": 12.5}], "generated": False, ...}}}
            }
        }

        Expected Output Structure:
        --------------------------
        The same message, plus "derived_data" (see the class documentation), and the power parameters that the
        environment declares, put in the parameters of their entity. For the example above:
        solar_generation = 12.5 kW and non_shiftable_load = 42.0 + 12.5 = 54.5 kW; and if the environment declares
        "33711_power" ("power_out_total", "kW", "derived_from": ["33711"]) for a PV panel that measures energy, the
        entity "PV01" has it too (with several energies in "derived_from", the powers are added):
        "33711_power": {"parameter_type_id": "power_out_total", "derived_from": ["33711"],
                        "final_values": [{"period_start": ..., "period_end": ..., "value": 28.8}],   # 0.12 kWh / (15 / 3600) h
                        "measurement_unit": "kW", "aggregation_method": "average", "generated": False, ...}
        and it is the one that "solar_generation" uses.

        A datum that is missing, malformed or in a unit that cannot be converted to kW is not used: the calculation is
        made without it and 'generated' is True. If there is no datum at all to make a calculation, its 'values' is
        None (no data) and 'generated' is True.

        Args:
            message (Dict[str, Any]): The message built by the Combination Logic.
            period_end (datetime): The end of the period, with a timezone.

        Returns:
            Dict[str, Any]: The message with the derived data.

        Raises:
            ValueError: If 'period_end' has no timezone.
        """
        # Guard Clause 1: Checks that 'period_end' has a timezone.
        if period_end.tzinfo is None:
            raise ValueError("'period_end' must have a timezone.")

        entities: Dict[str, Dict[str, Any]] = message.get("entities", {})
        period_start: datetime = period_end - timedelta(seconds=self._frequency_seconds)

        # The power parameters that come from energy are built first, so that the derived data are worked out from
        # power whatever the Telemetry System measures. If a power is already in the message, it is an empty one that the
        # Missing Data approach made because the schema says "necessary": true, and the power built from the energies
        # takes its place.
        entities_with_power: Dict[str, Dict[str, Any]] = {}
        for entity_id, entity in entities.items():
            parameters = entity.get("parameters") if isinstance(entity, dict) else None
            if not isinstance(parameters, dict):
                entities_with_power[entity_id] = entity
                continue
            entity_schema = self._entities_schema.get(entity_id)
            power_parameters = {
                twin_id: power_twin(
                    [parameters[source_id] for source_id in sources if source_id in parameters],
                    entity_schema["parameters"][twin_id],
                    incomplete=any(source_id not in parameters for source_id in sources)
                )
                for twin_id, sources in self._power_twins(entity_schema).items()
                if any(source_id in parameters for source_id in sources)
            }
            entities_with_power[entity_id] = {**entity, "parameters": {**parameters, **power_parameters}}

        solar_generation, solar_generated, solar_used = self._sum_power(
            entities_with_power, Label.PV_PANEL, ParamLabel.POWER_OUT_TOTAL
        )
        grid_in, grid_in_generated, grid_in_used = self._sum_power(
            entities_with_power, Label.GRID_METER, ParamLabel.POWER_IN_TOTAL
        )
        grid_out, grid_out_generated, grid_out_used = self._sum_power(
            entities_with_power, Label.GRID_METER, ParamLabel.POWER_OUT_TOTAL
        )
        battery_charge, charge_generated, charge_used = self._sum_power(
            entities_with_power, Label.BATTERY, ParamLabel.POWER_IN_TOTAL
        )
        battery_discharge, discharge_generated, discharge_used = self._sum_power(
            entities_with_power, Label.BATTERY, ParamLabel.POWER_OUT_TOTAL
        )

        # A datum that cannot be used is left out of the calculation. If no datum of the calculation can be used,
        # there is nothing to calculate and the result is None (no data), which is not the same as 0.0.
        non_shiftable_load: Optional[float] = None
        if solar_used + grid_in_used + grid_out_used + charge_used + discharge_used > 0:
            non_shiftable_load = grid_in + solar_generation - grid_out + battery_discharge - battery_charge

            # The balance can be slightly negative because of measurement noise, but a load cannot be negative.
            if non_shiftable_load < 0:
                self._logger.debug(
                    f"{self._LOG_PREFIX} Negative balance ({non_shiftable_load}) set to 0."
                )
                non_shiftable_load = 0.0

        derived_data = {
            "solar_generation": self._build_parameter(
                solar_generation if solar_used > 0 else None, period_start, solar_generated
            ),
            "non_shiftable_load": self._build_parameter(
                non_shiftable_load, period_start,
                solar_generated or grid_in_generated or grid_out_generated or charge_generated or discharge_generated
            ),
        }

        return {**message, "entities": entities_with_power, "derived_data": derived_data}

    def _build_parameter(self, value: Optional[float], period_start: datetime, generated: bool) -> Dict[str, Any]:
        """Builds a piece of derived data with the fields of the parameters of the entities.

        If 'value' is None (no data to calculate it), 'values' is None and 'generated' is True.
        """
        if value is None:
            return {
                "values": None,
                "measurement_unit": self._MEASUREMENT_UNIT,
                "aggregation_method": AggregationLabel.AVERAGE.value,
                "generated": True,
            }
        return {
            # A derived datum is worked out from the 'final_values' of the parameters, so it has a single list
            # 'values', and not 'original_values' and 'final_values'.
            "values": [{
                "period_start": format_timestamp(period_start),
                "period_end": format_timestamp(period_start + timedelta(seconds=self._frequency_seconds)),
                "value": value
            }],
            "measurement_unit": self._MEASUREMENT_UNIT,
            "aggregation_method": AggregationLabel.AVERAGE.value,
            "generated": generated,
        }

    def _sum_power(
            self, entities: Dict[str, Dict[str, Any]], entity_type: Label, parameter_type: ParamLabel
    ) -> tuple:
        """Sums the first value of every parameter of the given type, in every entity of the given type.

        The sum is in kW. Before adding, each value is checked: if the 'measurement_unit' of its parameter is not
        kW, the value is converted to kW (e.g., 500 W -> 0.5 kW). A parameter without 'measurement_unit' is taken
        as already in kW. If the unit cannot be converted to kW (e.g., "kWh"), the value is not used and a warning is
        logged.

        A parameter that has no usable value (e.g., its 'final_values' is None because the entity sent no data, or its
        unit cannot be converted) adds nothing to the sum, and it makes the result 'generated': the sum is not made
        only of measured data.

        Returns:
            tuple: (the sum, True if any value used was synthesised or any parameter had no usable value, the number
                of values used in the sum).
        """
        total: float = 0.0
        generated: bool = False
        used: int = 0
        for entity_id, entity in entities.items():
            if entity.get("entity_type_id") != entity_type.value:
                continue
            for parameter_id, parameter in entity.get("parameters", {}).items():
                if parameter.get("parameter_type_id") != parameter_type.value:
                    continue
                values = parameter.get("final_values") or []
                first_value = values[0].get("value") if values and isinstance(values[0], dict) else None
                if isinstance(first_value, (int, float)) and not isinstance(first_value, bool):
                    # Every value is added in kW
                    unit = parameter.get("measurement_unit")
                    try:
                        value = first_value if unit is None else convert(first_value, unit, self._MEASUREMENT_UNIT)
                    except ValueError as err:
                        self._logger.warning(
                            f"{self._LOG_PREFIX} The parameter '{parameter_id}' of '{entity_id}' is in '{unit}', which "
                            f"cannot be converted to {self._MEASUREMENT_UNIT}, so it is not used: {err}"
                        )
                        generated = True
                        continue
                    total += value
                    used += 1
                    generated = generated or bool(parameter.get("generated", False))
                else:
                    generated = True
        return total, generated, used
