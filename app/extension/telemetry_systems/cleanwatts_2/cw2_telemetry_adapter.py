# --- Standard Library Imports ---
import datetime
import json
import threading
from typing import Any, Dict, List, Optional

# --- Internal Framework Imports ---
from app.core.data_ingestion.telemetry_adapter_base import TelemetryAdapterBase
from app.core.utils.logger import LoggingUtils
from app.extension.utils.labels import PARAMETER_TYPE_EXPECTED_TYPES, Label

TIMESTAMP_FORMAT = "%Y-%m-%d %H:%M:%S %z"

# A lifetime reading older than this (in seconds) is considered too old to
# compute a meaningful delta against.
MAX_LIFETIME_READING_AGE_SECONDS = 120

# How far from a whole minute a reading that is reported once per minute can arrive, and still be dated with it
MINUTE_READING_TOLERANCE_SECONDS = 5

_LABEL_STRATEGIES = {}


def register_label_strategy(name: str):
    """Registers an adaptation strategy for an entity type id.

    Args:
        name (str): Entity type id the strategy handles.

    Returns:
        Callable: A decorator that registers the strategy function.
    """
    def decorator(func):
        _LABEL_STRATEGIES[name] = func
        return func

    return decorator


class CW2TelemetryAdapter(TelemetryAdapterBase):
    """Adapter for Cleanwatts v2 (Shelly MQTT/AMQP) telemetry.

    Converts raw Shelly energy meter data into standardized canonical entity
    messages. For parameters that report a
    running lifetime total instead of a per-interval reading, it computes the
    per-period delta.

    Besides the messages that are a JSON object (e.g., Shelly Pro 3EM, "status/emdata:0"), it also handles the
    first-generation Shelly messages (e.g., Shelly EM3), where each message is one single number. The topic of such a
    message already says what the number is (e.g., ".../emeter/0/energy"), and the parameters are chosen by topic, so
    the number is the value of the parameter whose topic matched, and its 'match_key' is not needed (it is optional
    for these parameters, and ignored).

    Two different units are involved, and they are kept apart:
    - the 'measurement_unit' of the parameter in the schema is the unit of the data that Percepta carries
      (the one that the adapter delivers): "kWh";
    - the 'source_measurement_unit' of the parameter in the source mapping is the unit in which the Shelly device
      reports (e.g., "Wh"). It is mandatory.
    The readings are converted from the second to the first after they are built, for all the adapters (see
    `convert_to_schema_units` of the base class).
    """

    _entities: dict
    _LOG_PREFIX: str = "CW2 Telemetry Adapter |"
    # Key under which the number of a message that is only a number (Shelly Gen1) is kept
    _SCALAR_KEY: str = "__value__"

    def __init__(
        self,
        environment: str,
        environment_specs: dict,
        source_mapping_rules: dict,
        logger: LoggingUtils,
        timezone: str = "UTC"
    ) -> None:
        """Initializes the Cleanwatts v2 adapter.

        Expected `environment_specs` Data Structure:
        -------------------------------------------
        {
            "group": "living lab",
            "entities": {
                "GR02": {
                    "entity_type_id": "grid_meter",
                    "parameters": {
                        "32df": {
                            "measurement_unit": "kWh",
                            "temporal_behavior": {
                                "cumulative": true,
                                "periodicity": {"value": 1, "unit": "min"},
                                "aggregation_operation": "sum",
                                "frequency_harmonisation": {"fill_operation": "linear"}
                            },
                            "parameter_type_id": "energy_in_l1"
                        },
                        "67fgh": {
                            "measurement_unit": "kWh",
                            "temporal_behavior": {
                                "cumulative": true,
                                "periodicity": {"value": 1, "unit": "min"},
                                "aggregation_operation": "sum",
                                "frequency_harmonisation": {"fill_operation": "linear"}
                            },
                            "parameter_type_id": "energy_in_total"
                        }
                    }
                }
            }
        }

        Expected `source_mapping_rules` Data Structure:
        ------------------------------------------------
        {
            "32df": {
                "fetch_key": "Shelly-shellyproem50-08f9e0e6a5a4",   # AMQP exchange the entity's messages come from
                "match_key": "a_total_act_energy",                  # Key of the value in the Shelly message
                "topic": "/status/emdata:0",                        # Topic the Shelly message is published on
                "shelly_accumulation": "lifetime",                  # "lifetime" (running total) or "minute" (energy of the last minute)
                "source_measurement_unit": "kWh"                    # Unit in which the device reports (mandatory)
            },
            "67fgh": {
                "fetch_key": "Shelly-shellyproem50-08f9e0e6a5a4",
                "match_key": "total_act_energy",
                "topic": "/status/emdata:0",
                "shelly_accumulation": "minute",
                "source_measurement_unit": "Wh"
            }
        }

        Args:
            environment (str): Name of the target environment (e.g., "R-H-02").
            environment_specs (dict): Entity schema for the environment.
            source_mapping_rules (dict): For each parameter id, its keys and Shelly settings.
            logger (LoggingUtils): Logging interface.
            timezone (str): Timezone used to timestamp readings. Defaults to "UTC".

        Raises:
            ValueError: If mandatory parameters are missing or empty.
            TypeError: If input arguments have the wrong type.
        """
        super().__init__(environment, timezone, logger)

        # --- Guard Clause 1: environment_specs must be a dictionary ---
        if not isinstance(environment_specs, dict):
            error_msg = (
                f"{self._LOG_PREFIX} Initialization error: 'environment_specs' must be a dictionary "
                f"for environment '{environment}'."
            )
            self._logger.error(error_msg)
            raise ValueError(error_msg)

        # --- Guard Clause 2: environment_specs must have a non-empty 'entities' dictionary ---
        entities_dict = environment_specs.get("entities")
        if not isinstance(entities_dict, dict) or not entities_dict:
            error_msg = (
                f"{self._LOG_PREFIX} Initialization error: 'entities' specification cannot be empty "
                f"for environment '{environment}'."
            )
            self._logger.error(error_msg)
            raise ValueError(error_msg)

        # --- Guard Clause 3: source_mapping_rules must be a dict ---
        if not isinstance(source_mapping_rules, dict):
            error_msg = (
                f"{self._LOG_PREFIX} Initialization error: 'source_mapping_rules' must be a dictionary, "
                f"got {type(source_mapping_rules).__name__} for environment '{environment}'."
            )
            self._logger.error(error_msg)
            raise TypeError(error_msg)

        self._entities = entities_dict
        self._source_mapping_rules = source_mapping_rules
        # Checks the units of the parameters and prepares the conversion of the readings to the units of the schema
        self._prepare_unit_conversion(entities_dict, source_mapping_rules)
        self._warn_about_accumulation(source_mapping_rules)

        # For each parameter, the last raw lifetime value reported by the
        # Shelly device (in the unit it reports in) and when it was recorded.
        # Used to compute the per-period delta for parameters whose
        # 'shelly_accumulation' (in the source mapping) is "lifetime".
        # Assumes parameter ids are unique across all entities.
        # Expected `_last_parameter_values` Data Structure:
        # --------------------------------------------------
        # {
        #     "32df": {"value": 4961.5, "ts": datetime(...)}
        # }
        self._last_parameter_values: Dict[str, dict] = {}
        # Protects '_last_parameter_values'. 'adapt' runs in another thread (see TelemetryPipelineService), so
        # several messages can be translated at the same time. Reading and writing that data are done holding
        # this lock.
        self._last_values_lock = threading.Lock()

        # Reverse lookup: remote exchange name -> entity_id
        # Expected `_source_to_entity` Data Structure:
        # --------------------------------------------
        # {
        #     "shelly-shellyproem50-08f9e0e6a5a4": "GR02"
        # }
        self._source_to_entity: Dict[str, str] = {}
        for param_id, rule in source_mapping_rules.items():
            for entity_id, entity_spec in self._entities.items():
                if param_id in entity_spec.get("parameters", {}):
                    exchange = self._exchange_of(rule["fetch_key"])
                    self._source_to_entity[exchange] = entity_id
                    break

    @staticmethod
    def _exchange_of(source: Any) -> str:
        """Gets the name of the exchange from the source of an envelope, or from a 'fetch_key'.

        The source that the RabbitMQ Input Handler puts in the envelope is the exchange followed by the queue that the
        message was consumed from: "<exchange>/<queue>". The queue changes (its name has a random part), so only the
        exchange is used to find the entity. The result is in lower case, so that the comparison ignores upper and lower
        case.

        Example: "Shelly-shellypro3em-0cb815fd4324/isep_consumer_927770"  ->  "shelly-shellypro3em-0cb815fd4324"
                 "Shelly-shellypro3em-0cb815fd4324/"                       ->  "shelly-shellypro3em-0cb815fd4324"
                 "Shelly-shellypro3em-0cb815fd4324"                        ->  "shelly-shellypro3em-0cb815fd4324"

        Args:
            source (Any): The 'source' of the envelope, or the 'fetch_key' of a rule.

        Returns:
            str: The name of the exchange.
        """
        return str(source).strip().strip("/").split("/")[0].strip().lower()

    def adapt(self, message: dict) -> Dict[str, Dict[str, Any]]:
        """Converts an incoming Cleanwatts v2 message into canonical entity messages.

        The readings are converted from the 'source_measurement_unit' of each parameter (source mapping) to its
        'measurement_unit' (schema), for example from Wh to kWh.

        Expected Input Data Structure (`message`):
        ------------------------------------------
        {
            "protocol": "AMQP",
            "source": "Shelly-shellyproem50-08f9e0e6a5a4/isep_consumer_927770",
            "status": null,
            "content_type": "application/octet-stream",
            "metadata": {},
            "payload": b'{"Topic":"shellyproem50-08f9e0e6a5a4/status/emdata:0","Message":"{\\"id\\":0,\\"a_total_act_energy\\":4961.521,\\"total_act_energy\\":45.2}"}'
        }

        Expected Output Structure (using the example configuration, with timezone "UTC",
        and a previous stored value of 4961.5 for parameter "32df"):
        ------------------------------------------------------------
        {
            "GR02": {
                "entity_type_id": "grid_meter",
                "parameters": {
                    "67fgh": {
                        "parameter_type_id": "energy_in_total",
                        "values": [{"timestamp": "2026-08-19 16:15:31 +0000", "value": 0.0452}]
                    },
                    "32df": {
                        "parameter_type_id": "energy_in_l1",
                        "values": [{"timestamp": "2026-08-19 16:15:31 +0000", "value": 0.021}]
                    }
                },
                "timestamp": "2026-08-19 16:15:31 +0000"
            }
        }

        Args:
            message (dict): Raw inbound AMQP message.

        Returns:
            Dict[str, Dict[str, Any]]: Standardized canonical entity messages, by entity id.
        """
        if not message:
            self._logger.debug(f"{self._LOG_PREFIX} Skipping empty message payload.")
            return {}

        now_dt = datetime.datetime.now(self._tz)
        timestamp = now_dt.strftime(TIMESTAMP_FORMAT)

        # 1. Extract entity and parameter info from the raw message
        canonical_message = self._normalize_ingress_payload(message)
        if not canonical_message:
            return {}

        entity_id = canonical_message["id"]
        entity_type_id = canonical_message["entity_type_id"]
        parameters_ids = canonical_message["parameters_ids"]
        raw_payload = canonical_message["raw_payload"]

        if not entity_type_id:
            self._logger.warning(
                f"{self._LOG_PREFIX} Entity '{entity_id}' has no 'entity_type_id' configured."
            )
            return {}

        # 2. Pick the strategy for this entity type
        if entity_type_id not in _LABEL_STRATEGIES:
            self._logger.warning(
                f"{self._LOG_PREFIX} No adaptation strategy registered for entity type '{entity_type_id}'."
            )
            return {}

        strategy_func = _LABEL_STRATEGIES[entity_type_id]

        entity_parameters = self._entities.get(entity_id, {}).get("parameters", {})

        adapted_parameters = strategy_func(
            self, entity_id, entity_parameters, parameters_ids, raw_payload, now_dt, timestamp
        )
        if not adapted_parameters:
            self._logger.debug(f"{self._LOG_PREFIX} No usable readings for entity '{entity_id}' in this message.")
            return {}

        # 3. Validate the received parameters' readings
        # Converts the readings from the unit of the source to the unit of the schema (see 'source_measurement_unit')
        adapted_parameters = self.convert_to_schema_units(adapted_parameters)
        adapted_parameters = self.parameters_validation(
            adapted_parameters, entity_parameters, PARAMETER_TYPE_EXPECTED_TYPES, entity_id
        )

        # Only correct data is sent: without any correct parameter there is no message
        if not adapted_parameters:
            self._logger.debug(f"{self._LOG_PREFIX} No correct data for entity '{entity_id}' in this message.")
            return {}

        return self._message_creator(adapted_parameters, entity_id, entity_type_id, timestamp)

    def _normalize_ingress_payload(self, message: dict) -> Optional[Dict[str, Any]]:
        """Finds the entity and its matching parameters for an incoming message, and
        decodes the Shelly message inside it.

        Expected Input Structure (`message`):
        -------------------------------------
        {
            "protocol": "AMQP",
            "source": "Shelly-shellyproem50-08f9e0e6a5a4/isep_consumer_927770",
            "status": null,
            "content_type": "application/octet-stream",
            "metadata": {},
            "payload": b'{"Topic":"shellyproem50-08f9e0e6a5a4/status/emdata:0","Message":"{\\"id\\":0,\\"total_act_energy\\":4961488.92,\\"total_act_ret_energy\\":0.0}"}'
        }

        Expected Output Structure:
        --------------------------
        {
            "id": "GR02",
            "entity_type_id": "grid_meter",
            "parameters_ids": ["32df", "67fgh"],
            "raw_payload": {"id": 0, "total_act_energy": 4961488.92, "total_act_ret_energy": 0.0}
        }

        Args:
            message (dict): Inbound AMQP message.

        Returns:
            Optional[Dict[str, Any]]: The entity id and type (None if the entity has no type
                configured), the ids of the parameters that match this message's topic, and
                the decoded Shelly message. None if the message cannot be matched to a known
                entity or parameter.
        """
        if not isinstance(message, dict):
            self._logger.warning(f"{self._LOG_PREFIX} Skipping message that is not a dictionary.")
            return None

        # 1. Get the exchange this message came from. The source of the envelope is "<exchange>/<queue>", so only the
        # part before the first "/" is the exchange.
        source = self._exchange_of(message.get("source"))

        # 2. Find the entity this message belongs to
        entity_id = self._source_to_entity.get(source)
        if not entity_id:
            self._logger.debug(f"{self._LOG_PREFIX} Could not map source '{source}' to any known entity.")
            return None

        # 3. Decode the payload if it's still bytes/string
        envelope_payload = message.get("payload")
        if isinstance(envelope_payload, (bytes, bytearray, str)):
            try:
                envelope_payload = json.loads(
                    envelope_payload if isinstance(envelope_payload, str) else envelope_payload.decode("utf-8"))
            except ValueError as err:
                self._logger.error(f"{self._LOG_PREFIX} Failed to decode payload: {err}")
                return None

        if not isinstance(envelope_payload, dict):
            self._logger.warning(
                f"{self._LOG_PREFIX} Skipping message of entity '{entity_id}': its payload is not a dictionary."
            )
            return None

        entity_spec = self._entities.get(entity_id, {})
        entity_type_id = entity_spec.get("entity_type_id")

        # 4. Find which of the entity's parameters match this message's topic
        message_topic = envelope_payload.get("Topic", "")
        entity_parameters = entity_spec.get("parameters", {})
        parameters_ids = [
            param_id for param_id in entity_parameters
            if self._source_mapping_rules.get(param_id, {}).get("topic")
            and message_topic.endswith(self._source_mapping_rules[param_id]["topic"])
        ]

        if not parameters_ids:
            self._logger.debug(
                f"{self._LOG_PREFIX} No parameters configured for entity '{entity_id}' match topic '{message_topic}'."
            )
            return None

        # 5. Decode the actual Shelly message
        raw_payload = envelope_payload.get("Message")
        if isinstance(raw_payload, (bytes, bytearray, str)):
            try:
                raw_payload = json.loads(raw_payload if isinstance(raw_payload, str) else raw_payload.decode("utf-8"))
            except ValueError as err:
                self._logger.error(f"{self._LOG_PREFIX} Failed to decode Shelly message: {err}")
                return None

        if not isinstance(raw_payload, dict):
            # First-generation Shelly (e.g., 3EM): one number per message, and the topic says what it is. The number is
            # kept under a fixed key, and it is the value of every parameter that matched the topic.
            if isinstance(raw_payload, bool) or not isinstance(raw_payload, (int, float)):
                return None
            raw_payload = {self._SCALAR_KEY: raw_payload}

        return {
            "id": entity_id,
            "entity_type_id": entity_type_id,
            "parameters_ids": parameters_ids,
            "raw_payload": raw_payload
        }

    def _warn_about_accumulation(self, source_mapping_rules: Dict[str, Dict[str, Any]]) -> None:
        """Warns about the parameters whose 'shelly_accumulation' is not "lifetime" or "minute".

        Those parameters are read as plain readings (like "minute"), so the warning only makes a typo visible
        (e.g., the old value "interval").

        Args:
            source_mapping_rules (Dict[str, Dict[str, Any]]): The source mapping rules of the parameters.
        """
        for param_id, rule in source_mapping_rules.items():
            accumulation = rule.get("shelly_accumulation") if isinstance(rule, dict) else None
            if accumulation is not None and accumulation not in ("lifetime", "minute"):
                self._logger.warning(
                    f"{self._LOG_PREFIX} Parameter '{param_id}' has an unknown 'shelly_accumulation' "
                    f"('{accumulation}'): it is read as a plain reading. Use \"lifetime\" or \"minute\"."
                )

    @staticmethod
    def _nearest_minute(now_dt: datetime.datetime) -> datetime.datetime:
        """Gives the whole minute that is closest to a time, if the time is close enough to it.

        A reading that the device reports once per minute arrives a little before or after the end of the minute.
        If the arrival is up to MINUTE_READING_TOLERANCE_SECONDS away from the closest whole minute, that minute is
        the time of the reading. Otherwise the time of arrival is kept.

        Examples (tolerance of 5 seconds):
            10:59:58.8 -> 11:00:00
            11:00:03.0 -> 11:00:00
            10:59:40.0 -> 10:59:40 (too far from both 10:59:00 and 11:00:00)

        Args:
            now_dt (datetime.datetime): Time of arrival, timezone-aware.

        Returns:
            datetime.datetime: The closest whole minute, or the time of arrival.
        """
        whole_minute = now_dt.replace(second=0, microsecond=0)
        if now_dt.second >= 30:
            whole_minute += datetime.timedelta(minutes=1)
        if abs((now_dt - whole_minute).total_seconds()) <= MINUTE_READING_TOLERANCE_SECONDS:
            return whole_minute
        return now_dt

    @register_label_strategy(Label.GRID_METER.value)
    def _grid_meter(
            self,
            entity_id: str,
            entity_parameters: dict,
            parameters_ids: List[str],
            raw_payload: dict,
            now_dt: datetime.datetime,
            timestamp: str
    ) -> Dict[str, Dict[str, Any]]:
        """Builds the canonical readings for a grid meter entity from the raw Shelly values.

        The readings stay in the unit of the device (the conversion to the unit of the schema is done afterwards).
        Readings that are not numbers are skipped.

        For parameters whose 'shelly_accumulation' is "minute", the device already reports the energy of the last
        minute (e.g., Shelly EM3 "energy"), so the value is a plain reading, with no delta.

        The devices send no time, but they report once per minute (in both cases), so the reading is dated with the
        whole minute that is closest to the time of arrival, if the arrival is up to MINUTE_READING_TOLERANCE_SECONDS
        away from it (see `_nearest_minute`).
        Example: arrival at 10:59:58.8 -> the reading is dated 11:00:00. Arrival at 10:59:40 -> dated 10:59:40.

        For parameters whose 'shelly_accumulation' (in the source mapping) is "lifetime", the Shelly device
        reports a running total since its own reset, not a per-interval value. In
        that case, the reading for this period is the delta between the current
        value and the last one stored, as long as that last value is no older than
        MAX_LIFETIME_READING_AGE_SECONDS. The reading is skipped if the last value is
        older, if there is no previous value yet, or if the delta is negative (the
        counter went backwards, e.g. after the device restarted). In all these cases,
        the current value and its timestamp are stored as the new baseline for next time.

        Last known values are tracked per parameter id, not per entity, so
        parameter ids are assumed to be unique across all entities.

        Expected Input Data Format (`raw_payload`):
        ------------------------------------------
        {
            "id": 0,
            "a_total_act_energy": 4961.521,
            "total_act_energy": 45.2
        }

        Expected Output Structure (with the example configuration, and a previous
        stored value of 4961.5 for parameter "32df"). The values are still in the unit of the device:
        ----------------------------------------------
        {
            "67fgh": {
                "parameter_type_id": "energy_in_total",
                "values": [{"timestamp": "2026-08-19 16:15:31 +0000", "value": 45.2}]
            },
            "32df": {
                "parameter_type_id": "energy_in_l1",
                "values": [{"timestamp": "2026-08-19 16:15:31 +0000", "value": 0.021}]
            }
        }

        Args:
            entity_id (str): Id of the grid meter entity.
            entity_parameters (dict): The entity's parameter definitions.
            parameters_ids (List[str]): Ids of the entity's parameters that match this message's topic.
            raw_payload (dict): Decoded Shelly message.
            now_dt (datetime.datetime): Current time, timezone-aware.
            timestamp (str): Current time, formatted as a string, used for the resulting readings.

        Returns:
            Dict[str, Dict[str, Any]]: The resulting parameters, with values in the unit of the device.
        """
        adapted_parameters: Dict[str, Dict[str, Any]] = {}

        for param_id in parameters_ids:
            param_spec = entity_parameters.get(param_id, {})
            parameter_type_id = param_spec.get("parameter_type_id")
            if not parameter_type_id:
                continue

            rule = self._source_mapping_rules[param_id]

            # The value stays in the unit of the device. The conversion to the unit of the schema is done afterwards
            # for all the adapters, with the 'source_measurement_unit' of the source mapping (see `adapt`).
            # A message that is only a number is the value of the parameter, whatever its 'match_key' is.
            if self._SCALAR_KEY in raw_payload:
                raw_value = raw_payload[self._SCALAR_KEY]
            elif rule.get("match_key"):
                raw_value = raw_payload.get(rule["match_key"])
            else:
                self._logger.warning(
                    f"{self._LOG_PREFIX} Parameter '{param_id}' of entity '{entity_id}' has no 'match_key' and the "
                    f"message is not a single number: skipping."
                )
                continue

            if raw_value is None:
                continue

            # Only numbers can be subtracted or converted. A bool is excluded because
            # Python treats True/False as the numbers 1/0, but they are not readings.
            if isinstance(raw_value, bool) or not isinstance(raw_value, (int, float)):
                self._logger.warning(
                    f"{self._LOG_PREFIX} Parameter '{param_id}' of entity '{entity_id}' (parameter type: {self._parameter_type(entity_id, param_id)}): "
                    f"skipping non-numeric reading: {raw_value!r}"
                )
                continue

            if rule.get("shelly_accumulation") == "lifetime":
                # Reads the previous reading and stores the current one as the new baseline (either way), in one go
                # with the lock: two messages at the same time could otherwise read the same previous reading, and the
                # same energy would be counted twice.
                with self._last_values_lock:
                    last_entry = self._last_parameter_values.get(param_id)
                    self._last_parameter_values[param_id] = {"value": raw_value, "ts": now_dt}

                if last_entry is None:
                    self._logger.debug(
                        f"{self._LOG_PREFIX} Parameter '{param_id}' of entity '{entity_id}' (parameter type: {self._parameter_type(entity_id, param_id)}): "
                        f"no previous lifetime reading, skipping until a baseline is established."
                    )
                    continue

                elapsed_seconds = (now_dt - last_entry["ts"]).total_seconds()
                if elapsed_seconds > MAX_LIFETIME_READING_AGE_SECONDS:
                    self._logger.debug(
                        f"{self._LOG_PREFIX} Parameter '{param_id}' of entity '{entity_id}' (parameter type: {self._parameter_type(entity_id, param_id)}): skipping reading, "
                        f"last known value is {elapsed_seconds:.0f}s old, older than the "
                        f"{MAX_LIFETIME_READING_AGE_SECONDS}s limit."
                    )
                    continue

                value = raw_value - last_entry["value"]

                if value < 0:
                    self._logger.warning(
                        f"{self._LOG_PREFIX} Lifetime counter of parameter '{param_id}' of entity "
                        f"'{entity_id}' went backwards ({last_entry['value']} -> {raw_value}). "
                        f"Skipping, and using the new value as the baseline."
                    )
                    continue
            else:
                value = raw_value

            # Every Shelly device publishes its energy once per minute, so the arrival time is moved to the whole
            # minute when it is close to it, for both "minute" and "lifetime" parameters.
            reading_timestamp = self._nearest_minute(now_dt).strftime(TIMESTAMP_FORMAT)

            adapted_parameters[param_id] = {
                "parameter_type_id": parameter_type_id,
                "values": [{
                    "timestamp": reading_timestamp,
                    "value": value
                }]
            }

        return adapted_parameters