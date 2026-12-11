# --- Standard Library Imports ---
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

# --- Internal Framework Imports ---
from app.core.data_processing.combination_logic_base import CombinationLogicBase
from app.core.utils.logger import LoggingUtils
from app.core.utils.type_compatibility import is_type_compatible
from app.core.utils.time_utils import duration_to_seconds, format_timestamp, parse_timestamp
from app.extension.utils.labels import PARAMETER_TYPE_EXPECTED_TYPES, AggregationLabel, Label


class EnergAIzeCombinationLogic(CombinationLogicBase):
    """Combination Logic of the EnergAIze instance.

    It takes the data of the period (already treated by the Data-Issue Handling Approaches) and builds the message
    that the EnergAIze algorithm expects: ONE value (or one series) for each parameter of each entity, together with
    the information that the algorithm needs to interpret it (unit, how the value was aggregated, when it starts and
    how often it repeats).

    How a parameter is reduced to the value of the period depends on its definition in the environment:

        - 'aggregation_operation' is "sum"                -> the sum of the readings of the period
        - 'aggregation_operation' is "average"            -> the average of the readings of the period
        - 'aggregation_operation' is "last_value"  -> the most recent reading of the period
        - no 'temporal_behavior'                          -> the same as a null 'aggregation_operation': nothing is
                                                             applied, all the readings are sent
        - a wrong 'aggregation_operation'                 -> the startup fails. If it still gets here, it is logged
                                                             and the parameter is treated as null
        - no 'periodicity' (and not aggregated)           -> each reading stands for the whole period
        - 'temporal_behavior' with a null                 -> all the readings of the period, as a series, and the
          'aggregation_operation'                            'aggregation_method' of the message is null

    Only the entities whose type is one of the `Label` of the extension (app/extension/utils/labels.py) go to the
    message. The other entities of the environment (if any) are ignored.
    """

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
                            "parameter_type_id": "energy",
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
            settings (Dict[str, Any]): The settings of the Data Processing container. This logic needs 'frequency_seconds', the length of the period.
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
        if isinstance(frequency_seconds, bool) or not isinstance(frequency_seconds, (int, float)) or frequency_seconds <= 0:
            raise ValueError(f"'frequency_seconds' must be a positive number, and it is {frequency_seconds!r}.")

        self._frequency_seconds: float = frequency_seconds
        self._entities_schema: Dict[str, Any] = environment["entities"]
        # The parameters whose wrong schema was already logged (once is enough, the period repeats every few seconds)
        self._reported_parameters: set = set()
        self._validate_schema()

    def combine(self, data: Dict[str, Dict[str, Any]], period_end: datetime) -> Dict[str, Any]:
        """Combines the data of a period into the message of the EnergAIze algorithm.

        Expected Input Structure:
        -------------------------
        data = {
            "PV01": {
                "entity_type_id": "pv_panel",
                "parameters": {
                    "33711": {
                        "parameter_type_id": "energy",
                        "generated": False,                              # Optional. True if its data was not received but generated (default False)
                        "values": [
                            {"timestamp": "2026-10-13 16:35:35 +0000", "value": 0.05},
                            {"timestamp": "2026-10-13 16:35:40 +0000", "value": 0.07}
                        ]
                    }
                },
                "timestamp": "2026-10-13 16:35:41 +0000"
            }
        }
        period_end = datetime(2026, 10, 13, 16, 35, 45, tzinfo=timezone.utc)

        Expected Output Structure:
        --------------------------
        For the input above, if the environment defines the parameter "33711" with the unit "kWh" and the
        'aggregation_operation' "sum", and 'frequency_seconds' is 15, the two readings (0.05 and 0.07) become 0.12:
        {
            "period_start": "2026-10-13 16:35:30 +0000",
            "period_end": "2026-10-13 16:35:45 +0000",
            "entities": {
                "PV01": {
                    "entity_type_id": "pv_panel",
                    "parameters": {
                        "33711": {
                            "parameter_type_id": "energy_out_total",
                            "original_values": [
                                {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 0.05},
                                {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 0.07}
                            ],
                            "final_values": [
                                {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 0.12}
                            ],
                            "measurement_unit": "kWh",
                            "aggregation_method": "sum",
                            "generated": False
                        }
                    }
                }
            }
        }

        Args:
            data (Dict[str, Dict[str, Any]]): The data of the period, by the id of the entity.
            period_end (datetime): The end of the period, with a timezone.

        Returns:
            Dict[str, Any]: The message of the period.

        Raises:
            ValueError: If 'period_end' has no timezone.
        """
        # Guard Clause 1: Checks that 'period_end' has a timezone.
        if period_end.tzinfo is None:
            raise ValueError("'period_end' must have a timezone.")

        period_start: datetime = period_end - timedelta(seconds=self._frequency_seconds)

        entities: Dict[str, Dict[str, Any]] = {}
        for entity_id, entity in data.items():
            entity_type_id = entity.get("entity_type_id")

            # Guard Clause 2: Ignores the entities whose type is not one of the `Label` values.
            if entity_type_id not in {label.value for label in Label}:
                self._logger.debug(
                    f"{self._LOG_PREFIX} Entity '{entity_id}' ignored: type '{entity_type_id}' is not a known type."
                )
                continue

            # Guard Clause 3: Ignores the entities that are not in the environment.
            entity_schema = self._entities_schema.get(entity_id)
            if entity_schema is None:
                self._logger.warning(f"{self._LOG_PREFIX} Entity '{entity_id}' ignored: it is not in the environment.")
                continue

            parameters: Dict[str, Any] = {}
            for parameter_id, parameter in entity.get("parameters", {}).items():
                # Guard Clause 4: Ignores the parameters that are not in the environment.
                parameter_schema = entity_schema.get("parameters", {}).get(parameter_id)
                if parameter_schema is None:
                    self._logger.warning(
                        f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' (parameter type: "
                        f"{parameter.get('parameter_type_id')}): ignored, it is not in the environment."
                    )
                    continue

                parameters[parameter_id] = self._build_parameter(
                    entity_id, parameter_id, parameter, parameter_schema, period_start
                )

            entities[entity_id] = {"entity_type_id": entity_type_id, "parameters": parameters}

        return {
            "period_start": format_timestamp(period_start),
            "period_end": format_timestamp(period_end),
            "entities": entities
        }

    def _build_parameter(
            self, entity_id: str, parameter_id: str, parameter: Dict[str, Any], parameter_schema: Dict[str, Any],
            period_start: datetime
    ) -> Dict[str, Any]:
        """Builds one parameter of the message.

        Expected Input Structure:
        -------------------------
        parameter = {
            "parameter_type_id": "power_in_total",
            "generated": False,                    # Optional. True if the data was not received but generated
            "values": [{"timestamp": "2026-10-13 16:35:35 +0000", "value": 2.0},
                       {"timestamp": "2026-10-13 16:35:40 +0000", "value": 3.0}]
        }
        parameter_schema = {
            "parameter_type_id": "power_in_total",
            "measurement_unit": "kW",
            "temporal_behavior": {"cumulative": False, "periodicity": {"value": 5, "unit": "s"},
                                  "aggregation_operation": "average", "frequency_harmonisation": {"fill_operation": "linear"}}
        }

        Expected Output Structure:
        --------------------------
        For the input above:
        {
            "parameter_type_id": "power_in_total",
            "original_values": [                   # The readings of the period, before the aggregation, each one with the
                {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:35 +0000", "value": 2.0},   # interval of its slot
                {"period_start": "2026-10-13 16:35:35 +0000", "period_end": "2026-10-13 16:35:40 +0000", "value": 3.0}    # (5 s). None if no values
            ],
            "final_values": [                      # After the aggregation_method (here, the average). None if there
                {"period_start": "2026-10-13 16:35:30 +0000", "period_end": "2026-10-13 16:35:45 +0000", "value": 2.5}    # are no values
            ],
            "measurement_unit": "kW",
            "aggregation_method": "average",
            "generated": False
        }

        Args:
            entity_id (str): Id of the entity of the parameter (only used in the logs).
            parameter_id (str): Id of the parameter (only used in the logs).
            parameter (Dict[str, Any]): The parameter as it arrives from the Data-Issue Handling Approaches.
            parameter_schema (Dict[str, Any]): The parameter in the environment.
            period_start (datetime): The start of the period.

        Returns:
            Dict[str, Any]: The parameter of the message.
        """
        # How the parameter is represented in the period depends only on the environment, not on the readings
        temporal_behavior: Optional[Dict[str, Any]] = parameter_schema.get("temporal_behavior")
        frequency_seconds: float = self._frequency_seconds
        slot_seconds: Optional[float]
        try:
            aggregation, slot_seconds = self._read_temporal_behavior(temporal_behavior)
        except ValueError as err:
            # The startup checked this (see '__init__'), so this only happens if the schema changed afterwards. The
            # parameter is sent without reduction (as if its 'aggregation_operation' was null), and the error is logged
            # once, so a wrong schema is visible without blocking the other parameters.
            if (entity_id, parameter_id) not in self._reported_parameters:
                self._reported_parameters.add((entity_id, parameter_id))
                self._logger.error(
                    f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' (parameter type: "
                    f"{parameter_schema.get('parameter_type_id')}): {err} Its readings are sent without aggregation "
                    f"('aggregation_method' null) until the schema is fixed."
                )
            aggregation, slot_seconds = None, None
        if aggregation is None and slot_seconds is not None:
            # A series repeats with the periodicity of the parameter, not with the one of the period.
            frequency_seconds = slot_seconds

        original_values: Optional[List[Any]]
        final_values: Optional[List[Any]]
        spans: Optional[List[tuple]] = None

        # --- Guard Clause: no values to work with ---
        # The Missing Data approach gives "values": None to a parameter that has no value in the period. That None is
        # kept as it is in 'original_values' and copied to 'final_values': there is nothing to aggregate.
        if parameter.get("values") is None:
            original_values = None
            final_values = original_values
            self._logger.debug(
                f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' (parameter type: "
                f"{parameter_schema.get('parameter_type_id')}): no value in the period, so its 'original_values' "
                f"and 'final_values' are None."
            )
        else:
            # The readings in time order, because the approaches do not promise it. A reading without a valid
            # timestamp cannot be placed in time, so it is ignored (and logged) instead of losing the whole period.
            timed_readings: List[tuple] = []
            for reading in parameter["values"]:
                try:
                    timed_readings.append((parse_timestamp(reading["timestamp"]), reading))
                except (ValueError, KeyError, TypeError):
                    self._logger.warning(
                        f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' (parameter type: "
                        f"{parameter_schema.get('parameter_type_id')}): reading ignored, it has no valid timestamp."
                    )
            timed_readings.sort(key=lambda timed_reading: timed_reading[0])

            # 'slot_seconds' (read above) is the seconds that one reading stands for (the length of its slot, see
            # '_covered_span'). Every parameter that has a periodicity has slots, cumulative or not: the timestamp of a
            # reading is the end of its slot. Without a periodicity, a reading stands for the whole period.
            period_end: datetime = period_start + timedelta(seconds=self._frequency_seconds)

            # Each value is validated on its own, so the interval of each valid value is kept next to it
            raw_values: List[Any] = []
            spans = []
            for timestamp, reading in timed_readings:
                valid_values = self._valid_values(
                    entity_id, parameter_id, parameter_schema.get("parameter_type_id"), [reading.get("value")]
                )
                if valid_values:
                    raw_values.append(valid_values[0])
                    spans.append(self._covered_span(timestamp, slot_seconds, period_start, period_end))

            if not raw_values:
                # Readings arrived, but none is usable: same as having no value in the period
                original_values = None
                final_values = original_values
                self._logger.debug(
                    f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' (parameter type: "
                    f"{parameter_schema.get('parameter_type_id')}): no valid readings in the period, so its "
                    f"'original_values' and 'final_values' are None."
                )
            else:
                # 'original_values' are the values of the readings of the period (after the Data-Issue Handling
                # Approaches), and 'final_values' are the ones after the aggregation_method. A series that is not
                # aggregated has the same values in both. 'original_values' is a copy, so that changing one list never
                # changes the other.
                original_values = list(raw_values)
                if aggregation is None:
                    final_values = raw_values
                else:
                    final_values = [self._reduce(aggregation, raw_values)]

        # Each value says the interval that it covers. A parameter that is aggregated has one value for the period, and
        # its readings (original_values) all belong to the period. A series that is not aggregated (aggregation is None)
        # has one value for each interval of its periodicity, one after the other from the start of the period.
        # Only a parameter with a periodicity can be placed one interval after the other.
        is_series: bool = aggregation is None and slot_seconds is not None
        values: Dict[str, Any] = {
            "original_values": self._as_intervals(original_values, period_start, frequency_seconds, is_series, spans),
            "final_values": self._as_intervals(final_values, period_start, frequency_seconds, is_series)
        }
        if "measurement_unit" in parameter_schema:
            values["measurement_unit"] = parameter_schema["measurement_unit"]
        values["aggregation_method"] = aggregation.value if aggregation else None

        result: Dict[str, Any] = {"parameter_type_id": parameter_schema.get("parameter_type_id"), **values}
        # The flag is the one of the parameter, set by the Data-Issue Handling Approaches (e.g., Missing Data)
        result["generated"] = bool(parameter.get("generated", False))
        return result

    def _read_temporal_behavior(
            self, temporal_behavior: Optional[Dict[str, Any]]
    ) -> tuple:
        """Reads how a parameter is reduced and how long one of its readings lasts.

        Example: {"periodicity": {"value": 5, "unit": "s"}, "aggregation_operation": "sum"} -> (SUM, 5.0).
        A state with {"aggregation_operation": "last_value"} (no periodicity) -> (LAST_VALUE, None).
        No temporal_behavior -> (None, None).

        Args:
            temporal_behavior (Optional[Dict[str, Any]]): The 'temporal_behavior' of the parameter in the schema.

        Returns:
            tuple: (aggregation, slot_seconds). The aggregation is None if nothing is applied (a series). 'slot_seconds' is None if the
                parameter has no periodicity (a reading then stands for the whole period).

        Raises:
            ValueError: If the 'aggregation_operation' is unknown, the periodicity is not valid, or it is missing in a
                cumulative parameter (the Frequency Harmonisation needs it).
        """
        # No temporal behavior: no reduction is applied (the same as a null 'aggregation_operation'), and a reading
        # stands for the whole period, as there is no periodicity.
        if not temporal_behavior:
            return None, None

        periodicity = temporal_behavior.get("periodicity")
        slot_seconds: Optional[float] = None
        if periodicity is not None:
            slot_seconds = duration_to_seconds(periodicity, "periodicity")

        operation_id: Optional[str] = temporal_behavior.get("aggregation_operation")
        if operation_id is None:
            # Not reduced (e.g., the prices of the day ahead). Without a periodicity, each reading stands for the
            # whole period.
            return None, slot_seconds

        try:
            aggregation = AggregationLabel(operation_id)
        except ValueError:
            valid = ", ".join(label.value for label in AggregationLabel)
            raise ValueError(f"Unknown aggregation_operation '{operation_id}' (valid: {valid}, or null).") from None
        if temporal_behavior.get("cumulative") is True and slot_seconds is None:
            raise ValueError("A cumulative parameter needs a 'periodicity'.")
        return aggregation, slot_seconds

    def _validate_schema(self) -> None:
        """Checks the 'temporal_behavior' of every parameter, so that a wrong schema stops the startup.

        Raises:
            ValueError: With the entity and the parameter, if a 'temporal_behavior' is not valid.
        """
        for entity_id, entity in self._entities_schema.items():
            parameters = entity.get("parameters") if isinstance(entity, dict) else None
            for parameter_id, parameter in (parameters.items() if isinstance(parameters, dict) else []):
                try:
                    self._read_temporal_behavior(
                        parameter.get("temporal_behavior") if isinstance(parameter, dict) else None
                    )
                except ValueError as err:
                    raise ValueError(
                        f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}': {err}"
                    ) from err

    @staticmethod
    def _as_intervals(
            values: Optional[List[Any]], period_start: datetime, frequency_seconds: float, is_series: bool,
            spans: Optional[List[tuple]] = None
    ) -> Optional[List[Dict[str, Any]]]:
        """Gives each value the interval that it covers: {"period_start": ..., "period_end": ..., "value": ...}.

        Args:
            values (Optional[List[Any]]): The values. None means that there is no data, and None is returned.
            period_start (datetime): The start of the period.
            frequency_seconds (float): The length of the interval of each value.
            is_series (bool): True if the values are one after the other (each interval starts where the previous
                one ends). False if they all belong to the same interval, the one that starts at the period start.
            spans (Optional[List[tuple]]): The interval (start, end) that each value really covers, one for each value.
                If given, it is used instead of the interval of the period (only for values that are not a series).

        Returns:
            Optional[List[Dict[str, Any]]]: The values with their intervals, or None if there are no values.
        """
        if values is None:
            return None
        intervals: List[Dict[str, Any]] = []
        for index, value in enumerate(values):
            if spans is not None and not is_series:
                span_start, span_end = spans[index]
                intervals.append(
                    {"period_start": format_timestamp(span_start), "period_end": format_timestamp(span_end), "value": value}
                )
                continue
            start = period_start + timedelta(seconds=frequency_seconds * index) if is_series else period_start
            end = start + timedelta(seconds=frequency_seconds)
            intervals.append({"period_start": format_timestamp(start), "period_end": format_timestamp(end), "value": value})
        return intervals

    @staticmethod
    def _covered_span(
            timestamp: datetime, slot_seconds: Optional[float], period_start: datetime, period_end: datetime
    ) -> tuple:
        """The interval of the period that a reading really covers.

        The reading of a parameter with a periodicity stands for a slot: the stretch of time before its timestamp that
        is as long as the periodicity (the timestamp is the end of the slot). A slot may be only partly inside the
        period, so the interval of the reading is the part of the slot inside the period. For a cumulative parameter,
        the Frequency Harmonisation has already cut the value to that part. For the others the value is not cut, but
        the interval is the same.
        A parameter without a periodicity (a state) has no slot: its readings cover the whole period.

        Example (period 10:50:45-10:51:00, periodicity of 1 minute):
            reading of 10:50:59 -> slot 10:49:59-10:50:59 -> covers 10:50:45-10:50:59
            reading of 10:51:59 -> slot 10:50:59-10:51:59 -> covers 10:50:59-10:51:00

        Args:
            timestamp (datetime): The timestamp of the reading (the end of its slot).
            slot_seconds (Optional[float]): The length of the slot. None if the parameter has no periodicity.
            period_start (datetime): The start of the period.
            period_end (datetime): The end of the period.

        Returns:
            tuple: (start, end) of the interval. The whole period if there is no slot, or the slot is not in it.
        """
        if slot_seconds is None:
            return period_start, period_end
        start = max(period_start, timestamp - timedelta(seconds=slot_seconds))
        end = min(period_end, timestamp)
        if start >= end:
            return period_start, period_end
        return start, end

    def _valid_values(self, entity_id: str, parameter_id: str, parameter_type_id: Optional[str],
                      values: List[Any]) -> List[Any]:
        """Keeps only the values whose type is the one that the Label expects for the parameter type.

        The expected type of each parameter type is in `PARAMETER_TYPE_EXPECTED_TYPES` (app/extension/utils/labels.py).
        A value that is None is not an error, it only means that there is no reading, so it is dropped silently. A
        value with another type (e.g., the text "abc" for a power) is dropped with a warning, so that it never reaches
        the sum or the average. A number that arrives as text (e.g., "12.5") is accepted and turned into a float, the
        same way `is_type_compatible` accepts it. A parameter type that is not in the mapping (e.g., 'flexibility',
        which is a dictionary) is not validated.

        Examples (for a 'power', which expects a float):
        ------------------------------------------------
        [2.0, "3.5", None, "abc"]  -> [2.0, 3.5]          # "abc" is dropped with a warning, None silently

        Examples (for an 'electric_vehicle', which expects a str):
        ----------------------------------------------------------
        ["2", None, 3]             -> ["2"]               # 3 is dropped with a warning

        Args:
            entity_id (str): Id of the entity (only used in the logs).
            parameter_id (str): Id of the parameter (only used in the logs).
            parameter_type_id (Optional[str]): The type of the parameter, e.g., "power".
            values (List[Any]): The values of the readings, in time order.

        Returns:
            List[Any]: The valid values, in the same order.
        """
        expected_type = PARAMETER_TYPE_EXPECTED_TYPES.get(parameter_type_id)
        if expected_type is None:
            return values

        valid_values: List[Any] = []
        for value in values:
            if value is None:
                continue
            if not is_type_compatible(value, expected_type):
                self._logger.warning(
                    f"{self._LOG_PREFIX} Parameter '{parameter_id}' of entity '{entity_id}' "
                    f"(parameter type: {parameter_type_id}): value {value!r} dropped, it expects {expected_type.__name__}."
                )
                continue
            valid_values.append(float(value) if expected_type in (float, int) else value)
        return valid_values

    @staticmethod
    def _reduce(aggregation: AggregationLabel, raw_values: List[Any]) -> Any:
        """Reduces the readings of a period to one value.

        Only the numbers count. A reading that is None (or not a number) is skipped, and if none is left the result
        is None, because there is nothing to sum or to average.

        Examples:
        ---------
        (SUM,  [0.05, 0.07])      -> 0.12
        (AVERAGE, [2.0, 3.0, None])  -> 2.5
        (LAST_VALUE, [1, 2, 3])         -> 3
        (LAST_VALUE, [1, None])         -> None      # The latest reading is the one that counts, even if it is empty
        (SUM,  [])                -> None

        Args:
            aggregation (AggregationLabel): SUM, AVERAGE or LAST_VALUE.
            raw_values (List[Any]): The values of the readings, in time order.

        Returns:
            Any: The value of the period.
        """
        if aggregation == AggregationLabel.LAST_VALUE:
            return raw_values[-1] if raw_values else None

        numbers = [value for value in raw_values if isinstance(value, (int, float)) and not isinstance(value, bool)]
        if not numbers:
            return None
        total = sum(numbers)
        return total if aggregation == AggregationLabel.SUM else total / len(numbers)
