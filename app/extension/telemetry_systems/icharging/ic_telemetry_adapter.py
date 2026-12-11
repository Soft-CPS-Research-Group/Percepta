# --- Standard Library Imports ---
import datetime
import json
import threading
from typing import Any, Dict, NamedTuple, Optional, Tuple, Union

# --- Internal Framework Imports ---
from app.core.data_ingestion.telemetry_adapter_base import TelemetryAdapterBase
from app.core.utils.logger import LoggingUtils
from app.extension.utils.labels import PARAMETER_TYPE_EXPECTED_TYPES, Label, ParamLabel

# i-charging does not send the chargers that have no session, so a charger that is not in a message may have stopped
# charging or may just be missing from it. Its last session (its power and its vehicle) is used while it is valid (the
# 'max_reading_age_seconds' of the parameter of its power), and after that, or if it never had one, the charger is
# reported with this power and without a vehicle. What is not from the message is sent with "generated": True.
ABSENT_CHARGER_POWER_KW = 0.0
#
# LIMITATION: it comes from the way the API of i-charging was made, and there is not much to do about it. A charger
# that is not in the message is always the same thing for the adapter, whatever the reason: it is not charging, it does
# not exist in i-charging, or its 'match_key' ("<serialnumber>_<plug>") is wrong in the 'source_mapping'. In all of them
# it is reported with ABSENT_CHARGER_POWER_KW (flagged "generated": True) and no vehicle, and there is no warning, because
# for a charger that is just not charging this is the normal case. A charger with a wrong 'match_key' is only noticed by
# its power, which is always zero and generated.


class GeneratedValue(NamedTuple):
    """A value that is not what the message says, but what the adapter put in its place (e.g., the last power of a
    charger that is missing from the message). A strategy returns it instead of the plain value, and the parameter is
    sent with "generated": True, so that the rest of Percepta knows that the value was not received. Missing Data
    keeps that flag: it only sets "generated" in a parameter that does not have it yet."""
    value: Any

# i-charging sends the data of the installation as a whole, in a single message: the sessions of all the chargers, the
# production of the PV, the state of charge of the battery and the readings of the meters. Nothing in the message says
# which entity or which parameter of the environment a value belongs to, so the adapter has to work it out. This table
# is the first step: from the types of an entity and of one of its parameters, it says where in the message the value of
# that parameter is, as the key of the observation and, inside it, the field.
# The names are the ones of the i-charging messages.
#   observation key    field     what it is                                                      match_key of the parameter
#   charging.session   power     power of the session of a charger (kW)                          "<serialnumber>_<plug>"
#   charging.session   user.id   user of the session of a charger (text)                        "<serialnumber>_<plug>"
#   pv.production      -         production of the PV (kW)                                       (not used)
#   battery.soc        -         state of charge of the battery (%)                              (not used)
#   meter.values       l1, l2,   power of a phase of a meter, or the total (l123) (kW)           id of the meter
#                      l3, l123
_SOURCES: Dict[tuple, tuple] = {
    (Label.ELECTRIC_VEHICLE_CHARGER.value, ParamLabel.POWER_IN_TOTAL.value): ("charging.session", "power"),
    (Label.ELECTRIC_VEHICLE_CHARGER.value, ParamLabel.ELECTRIC_VEHICLE.value): ("charging.session", "user.id"),
    (Label.PV_PANEL.value, ParamLabel.POWER_OUT_TOTAL.value): ("pv.production", None),
    (Label.BATTERY.value, ParamLabel.STATE_OF_CHARGE.value): ("battery.soc", None),
    (Label.GRID_METER.value, ParamLabel.POWER_IN_L1.value): ("meter.values", "l1"),
    (Label.GRID_METER.value, ParamLabel.POWER_IN_L2.value): ("meter.values", "l2"),
    (Label.GRID_METER.value, ParamLabel.POWER_IN_L3.value): ("meter.values", "l3"),
    (Label.GRID_METER.value, ParamLabel.POWER_IN_TOTAL.value): ("meter.values", "l123"),
}

# `_SOURCES` says where in the message the value of a parameter is, but some keys have the values of several devices:
# 'charging.session' has one session for each charger that is charging, and 'meter.values' one reading for each meter.
# For these keys the key alone is not enough, so the parameter also needs its 'match_key' (in 'source_mapping_rules') to
# say which device it is: "<serialnumber>_<plug>" of a charger, or the id of a meter.
# The PV and the battery are the opposite. In the message, 'pv.production' is a single number with the production of
# the PV of the installation, and 'battery.soc' a single number with the state of charge of the battery, without the id
# of any device. There is nothing to choose between, so the value is for the PV or battery parameter of the environment
# and they do not use a 'match_key'. If the environment has more than one PV parameter, the production is divided between
# them.
_KEYS_WITH_MATCH_KEY = {"charging.session", "meter.values"}

# Adaptation strategies registered by observation key.
_OBSERVATION_STRATEGIES = {}


def register_observation_strategy(name: str):
    """Registers an adaptation strategy for a key of the observation of i-charging.

    A strategy receives the parameters of the environment that read that key (the ones in `_parameters` under that key),
    the value of the key in the message and the time of the message. It returns a dictionary with the value of each of
    those parameters, by parameter id, e.g. {"evc01_power_in_total": 7.4, "evc01_connected_vehicle": "u1"}. A value that
    was not in the message but was put there by the adapter is returned as a `GeneratedValue`, e.g.
    {"evc01_power_in_total": GeneratedValue(7.4)}, and its parameter is sent with "generated": True. A parameter
    without a value in this message has None, or is not in the dictionary, and it is not sent. A strategy that cannot use
    its key at all (e.g., it is not a list) logs it and returns an empty dictionary. The value is in the unit of the
    message: the conversion to the unit of the schema is done afterwards, for all the parameters.

    Args:
        name (str): Key of the observation the strategy handles, e.g. "pv.production".

    Returns:
        Callable: A decorator that registers the strategy function.
    """
    def decorator(func):
        _OBSERVATION_STRATEGIES[name] = func
        return func

    return decorator


class ICTelemetryAdapter(TelemetryAdapterBase):
    """Adapter for i-charging (IC) telemetry.

    i-charging sends one message per installation, with the charging sessions in progress, the production of the PV, the
    state of charge of the battery and the readings of the meters. The parameters of the environment that are
    translated are the ones in `_SOURCES` (above). The flexibility of the sessions is not translated.

    Only what is in the message and has a parameter in the environment is sent. The chargers are the exception: i-charging
    does not send the ones that have no session, so each charger of the environment gets a power in every message. It is
    the power of its session or, if the charger is not in the message, its last power as long as that power is still
    valid (the 'max_reading_age_seconds' of the parameter, in its 'temporal_behavior'), and ABSENT_CHARGER_POWER_KW
    otherwise (or if it never had one). A parameter without 'max_reading_age_seconds' has no validity. The vehicle of the
    charger is used in the same way, and always with the power it came with: the last power and the last vehicle of a
    charger are from the same message, never from different ones. After the validity the charger has no vehicle. The same is done when the power of a session is not a number (it is
    logged). What the adapter puts in the place of what the message says is sent with "generated": True.
    """

    _entities: dict
    _LOG_PREFIX: str = "IC Telemetry Adapter |"

    def __init__(
        self,
        environment: str,
        environment_specs: dict,
        source_mapping_rules: dict,
        logger: LoggingUtils,
        timezone: str = "UTC"
    ) -> None:
        """Initializes the i-charging adapter.

        Expected `environment_specs` Data Structure:
        -------------------------------------------
        {
            "group": "i-charging headquarters 3Phase",
            "entities": {
                "EVC01": {
                    "entity_type_id": "ev_charger",
                    "parameters": {
                        "evc01_power_in_total": {
                            "parameter_type_id": "power_in_total", "measurement_unit": "kW",
                            "temporal_behavior": {"max_reading_age_seconds": 45}    # Optional: how long its last power and vehicle are valid
                        },
                        "evc01_connected_vehicle": {"parameter_type_id": "electric_vehicle"}
                    }
                },
                "PV01": {"entity_type_id": "pv_panel", "parameters": {"pv01_power_out_total": {"parameter_type_id": "power_out_total", "measurement_unit": "kW"}}},
                "B01": {"entity_type_id": "battery", "parameters": {"b01_soc": {"parameter_type_id": "state_of_charge", "measurement_unit": "ratio"}}},
                "GR01": {"entity_type_id": "grid_meter", "parameters": {"gr01_power_in_l1": {"parameter_type_id": "power_in_l1", "measurement_unit": "kW"}}}
            }
        }

        Expected `source_mapping_rules` Data Structure:
        ------------------------------------------------
        {
            "evc01_power_in_total": {"match_key": "AC000001_1", "source_measurement_unit": "kW"},     # "<serialnumber>_<plug>"
            "evc01_connected_vehicle": {"match_key": "AC000001_1"},
            "pv01_power_out_total": {"match_key": "pv.production", "source_measurement_unit": "kW"},  # The match_key is not used
            "b01_soc": {"match_key": "battery.soc", "source_measurement_unit": "%"},                  # The match_key is not used
            "gr01_power_in_l1": {"match_key": "PT", "source_measurement_unit": "kW"}                  # Id of the meter
        }

        Args:
            environment (str): Name of the environment (the installation).
            environment_specs (dict): Schema of the environment.
            source_mapping_rules (dict): For each parameter id, its keys.
            logger (LoggingUtils): Logger of the environment.
            timezone (str): Timezone of the timestamps of the readings. Defaults to "UTC".

        Raises:
            ValueError: If the schema is missing or has no entities, or a 'max_reading_age_seconds' is not a number
                above zero.
            TypeError: If 'source_mapping_rules' is not a dictionary.
        """
        super().__init__(environment, timezone, logger)

        if not isinstance(environment_specs, dict) or not isinstance(environment_specs.get("entities"), dict) \
                or not environment_specs["entities"]:
            error_msg = (
                f"{self._LOG_PREFIX} Initialization error: 'environment_specs' must have a non-empty 'entities' "
                f"dictionary for environment '{environment}'."
            )
            self._logger.error(error_msg)
            raise ValueError(error_msg)

        if not isinstance(source_mapping_rules, dict):
            error_msg = (
                f"{self._LOG_PREFIX} Initialization error: 'source_mapping_rules' must be a dictionary, "
                f"got {type(source_mapping_rules).__name__} for environment '{environment}'."
            )
            self._logger.error(error_msg)
            raise TypeError(error_msg)

        self._entities = environment_specs["entities"]
        self._source_mapping_rules = source_mapping_rules
        self._prepare_unit_conversion(self._entities, source_mapping_rules)

        # The parameters of the environment, grouped by the key of the observation they read. It is only filled here, so it
        # needs no lock.
        # Expected `_parameters` Data Structure:
        # {
        #     "charging.session": {                         # Key of the observation (see `_SOURCES`)
        #         "evc01_power_in_total": {                 # Id of the parameter
        #             "entity_id": "EVC01",                 # The entity the parameter belongs to
        #             "match_key": "AC000001_1",            # Its 'match_key', only for the keys in `_KEYS_WITH_MATCH_KEY`: which
        #                                                   # charger ("<serialnumber>_<plug>") or meter id. Empty for the others
        #             "field": "power",                     # Where its value is inside that key (None if the key is the value)
        #             "validity": timedelta(seconds=45)     # Only for the power of a charger: for how long its last power and vehicle are used
        #                                                   # when the charger is missing from a message (zero for the others)
        #         },
        #         "evc01_connected_vehicle": {"entity_id": "EVC01", "match_key": "AC000001_1", "field": "user.id", "validity": timedelta(0)},
        #         "evc02_power_in_total": {"entity_id": "EVC02", "match_key": "AC000002_1", "field": "power", "validity": timedelta(seconds=45)},
        #         "evc02_connected_vehicle": {"entity_id": "EVC02", "match_key": "AC000002_1", "field": "user.id", "validity": timedelta(0)}
        #     },
        #     "pv.production": {
        #         "pv01_power_out_total": {"entity_id": "PV01", "match_key": "", "field": None, "validity": timedelta(0)}
        #     },
        #     "battery.soc": {
        #         "b01_soc": {"entity_id": "B01", "match_key": "", "field": None, "validity": timedelta(0)}
        #     },
        #     "meter.values": {
        #         "gr01_power_in_l1": {"entity_id": "GR01", "match_key": "PT", "field": "l1", "validity": timedelta(0)},
        #         "gr01_power_in_l2": {"entity_id": "GR01", "match_key": "PT", "field": "l2", "validity": timedelta(0)},
        #         "gr01_power_in_l3": {"entity_id": "GR01", "match_key": "PT", "field": "l3", "validity": timedelta(0)},
        #         "gr01_power_in_total": {"entity_id": "GR01", "match_key": "PT", "field": "l123", "validity": timedelta(0)}
        #     }
        # }
        self._parameters: Dict[str, Dict[str, Dict[str, Any]]] = {}
        # Two parameters of the environment could be set up to read the same value of the message (e.g., two parameters with
        # the power of the same charger). This set has where the parameters already seen read from, so that the second one
        # can be found. Where a parameter reads from is (observation key, field, match_key), e.g.
        # ("charging.session", "power", "AC000001_1").
        taken = set()
        for entity_id, entity in self._entities.items():
            for param_id, parameter in (entity.get("parameters") or {}).items():
                # A parameter without a rule in 'source_mapping_rules' is not given by i-charging (e.g., a derived one)
                rule = source_mapping_rules.get(param_id)
                if rule is None:
                    continue

                # Where in the message of i-charging the parameter is, from the types of its entity and of the parameter
                where = f"Parameter '{param_id}' of entity '{entity_id}' (parameter type: {parameter.get('parameter_type_id')})"
                observation_key, field = _SOURCES.get((entity.get("entity_type_id"), parameter.get("parameter_type_id")), (None, None))
                if observation_key is None:
                    self._logger.warning(f"{self._LOG_PREFIX} {where}: i-charging does not provide it for an entity of type "
                                         f"'{entity.get('entity_type_id')}', so it is ignored.")
                    continue

                # The match_key says which charger or meter it is, so the keys with several of them need it. The other
                # keys (PV and battery) have a single value, so a match_key given to them is dropped.
                match_key = str(rule.get("match_key", "")).strip() if isinstance(rule, dict) else ""
                if observation_key in _KEYS_WITH_MATCH_KEY and not match_key:
                    self._logger.warning(f"{self._LOG_PREFIX} {where}: it has no 'match_key' in 'source_mapping_rules'.")
                    continue
                if observation_key not in _KEYS_WITH_MATCH_KEY:
                    match_key = ""

                # Two parameters that read the same thing (e.g., the power of the same charger) would send the same value
                # twice, so only the first one is kept. The exception is the production of the PV: the installation can have
                # several PV parameters, and the production is divided between them (see `_adapt_pv_production`).
                identity = (observation_key, field, match_key)
                if identity in taken and observation_key != "pv.production":
                    self._logger.warning(f"{self._LOG_PREFIX} {where}: it reads the same as another parameter. Ignored.")
                    continue
                taken.add(identity)

                # How long the last power and vehicle of a charger are valid ('max_reading_age_seconds' of the parameter). Without it,
                # or for any other parameter, it is not valid at all (zero).
                validity = datetime.timedelta(0)
                if observation_key == "charging.session" and field == "power":
                    max_age = (parameter.get("temporal_behavior") or {}).get("max_reading_age_seconds")
                    if max_age is not None and (isinstance(max_age, bool) or not isinstance(max_age, (int, float)) or max_age <= 0):
                        error_msg = (
                            f"{self._LOG_PREFIX} Initialization error: 'max_reading_age_seconds' of parameter '{param_id}' of "
                            f"entity '{entity_id}' must be a number above zero, got {max_age!r}."
                        )
                        self._logger.error(error_msg)
                        raise ValueError(error_msg)
                    validity = datetime.timedelta(seconds=max_age or 0)

                # Kept under the key of the observation it reads, so `adapt` can give each strategy its own parameters
                self._parameters.setdefault(observation_key, {})[param_id] = {
                    "entity_id": entity_id, "match_key": match_key, "field": field, "validity": validity}

        # The last session of each charger, that is, its power and its vehicle, and the time of the message they came in,
        # to use them when the charger is missing from a message. The power and the vehicle are always from the same
        # message, so they are kept together and are used (or not) together. 'adapt' runs in another thread and several
        # messages can be translated at the same time, so this is read and changed holding the lock.
        # Expected `_last_session` Data Structure, by the match_key of the charger:
        # {"AC000001_1": {"power": 7.4, "vehicle": "u1", "time": datetime(...)}}      (the vehicle is None if it had none)
        self._last_session: Dict[str, Dict[str, Any]] = {}

        # The chargers that have a session in a message but are not in the environment, already logged: the warning is
        # shown once for each charger, and not in every message. Filled in the thread of 'adapt', so it needs the lock.
        self._unknown_chargers_logged: set = set()
        self._last_session_lock = threading.Lock()

    def adapt(self, message: Union[dict, bytes, str]) -> Dict[str, Dict[str, Any]]:
        """Converts an i-charging message into canonical messages, one per entity.

        Expected Input Format (`message`):
        -----------------------------------
        {
            "protocol": "RabbitMQ",
            "source": "i-charging headquarters 3Phase",
            "metadata": {},
            "payload": {
                "installation": "i-charging headquarters 3Phase",
                "observation": {
                    "time": "2026-12-10T20:00:00.511Z",
                    "battery.soc": 50.0,
                    "pv.production": 12.5,
                    "charging.session": [
                        {"id": "s1", "serialnumber": "AC000001", "user.id": "u1", "card.id": "c1", "plug": 1,
                         "soc": 45, "power": 7.4, "flexibility": {...}}
                    ],
                    "meter.values": [{"id": "PT", "l1": 14.0, "l2": 14.0, "l3": 14.0, "l123": 42.0}]
                }
            }
        }

        Input Format in case of an error:
        ---------------------------------
        i-charging reports an error with a code and its meaning, in the same place as the observation, the payload. Code 06
        is the one that can arrive in the queue of the installation: it is sent when the installation stops emitting
        real-time data, before i-charging closes the queue. The adapter logs a warning and returns no data.
        {
            "protocol": "RabbitMQ",
            "source": "i-charging headquarters 3Phase",
            "metadata": {},
            "payload": {
                "error": 6,
                "description": "The installation 'i-charging headquarters 3Phase' will stop producing data."
            }
        }

        Expected Output Structure (the charger "AC000001_1" has a session):
        -------------------------------------------------------------------
        {
            "EVC01": {
                "entity_type_id": "ev_charger",
                "parameters": {
                    "evc01_power_in_total": {
                        "parameter_type_id": "power_in_total",
                        "values": [{"timestamp": "2026-12-10 20:00:00 +0000", "value": 7.4}]
                    },
                    "evc01_connected_vehicle": {
                        "parameter_type_id": "electric_vehicle",
                        "values": [{"timestamp": "2026-12-10 20:00:00 +0000", "value": "u1"}]
                    }
                },
                "timestamp": "2026-12-10 20:00:00 +0000"
            },
            "PV01": {... "pv01_power_out_total": {... "value": 12.5} ...},
            "B01": {... "b01_soc": {... "value": 0.5} ...},
            "GR01": {... "gr01_power_in_l1": {... "value": 14.0} ...}
        }

        Args:
            message (Union[dict, bytes, str]): The envelope of the message that arrived.

        Returns:
            Dict[str, Dict[str, Any]]: The canonical messages by entity id, or an empty dictionary if there is nothing
                to send.
        """
        # The time the message arrived, taken first so that nothing that follows changes it
        now_dt = datetime.datetime.now(self._tz)

        payload = self._decode_payload(message)
        if payload is None:
            return {}

        # i-charging reports its errors as messages with a code and its meaning, e.g. {"error": 6, "description": "The
        # installation X will stop producing data."} (the API document, "Proposta de API v4", lists codes 01 to 07)
        if "error" in payload:
            self._logger.warning(
                f"{self._LOG_PREFIX} i-charging sent an error: code '{payload.get('error')}', "
                f"{payload.get('description')!r}. No data in this message."
            )
            return {}

        observation = payload.get("observation")
        if not isinstance(observation, dict):
            self._logger.warning(f"{self._LOG_PREFIX} Skipping message with no 'observation' object.")
            return {}

        moment = self._moment(observation.get("time"), now_dt)
        timestamp = moment.astimezone(self._tz).strftime("%Y-%m-%d %H:%M:%S %z")

        # Each key of the message is handled by its strategy, which returns the value of each parameter that reads that
        # key, by parameter id (the values are in the unit of the message, they are converted below):
        #   charging.session  The power (kW) of every charger of the environment, even the ones without a session, and its
        #                     user. Here EVC01 and EVC03 are charging, EVC02 is not (its last power and user are used if
        #                     they are still valid, otherwise 0.0 and None):
        #                       {"evc01_power_in_total": 7.4, "evc01_connected_vehicle": "u1",
        #                        "evc02_power_in_total": 0.0, "evc02_connected_vehicle": None,
        #                        "evc03_power_in_total": 11.0, "evc03_connected_vehicle": "u3", ...}
        #   pv.production     The production divided equally between the PV parameters of the environment:
        #                       {"pv01_power_out_total": 12.5}                                  (a single PV parameter)
        #                       {"pv01_power_out_total": 6.25, "pv02_power_out_total": 6.25}    (two PV parameters)
        #   battery.soc       {"b01_soc": 50.0}
        #   meter.values      One value for each parameter of the meters of the environment that are in the message.
        #                     The meter "PT" is in the message, with all its fields:
        #                       {"gr01_power_in_l1": 14.0, "gr01_power_in_l2": 13.8, "gr01_power_in_l3": 14.2,
        #                        "gr01_power_in_total": 42.0}
        #                     The meter "PT" is in the message, but without the field 'l2' (its parameter is None):
        #                       {"gr01_power_in_l1": 14.0, "gr01_power_in_l2": None, "gr01_power_in_l3": 14.2,
        #                        "gr01_power_in_total": 42.0}
        #                     The meter "PT" is not in the message (only another one, not in the environment): {}
        # A value that the adapter put in the place of what the message did not have (a GeneratedValue, e.g. the last
        # power of a charger) is sent with "generated": True. A parameter whose value is None (e.g., it is not a number)
        # is not sent. A key with no strategy (e.g., 'time', the
        # flexibility), or that no parameter of the environment reads, is skipped. 
        by_entity: Dict[str, Dict[str, Any]] = {}       # The value of each parameter, grouped by entity
        for observation_key, observation_value in observation.items():
            strategy = _OBSERVATION_STRATEGIES.get(observation_key)
            parameters = self._parameters.get(observation_key)
            if strategy is None or not parameters:      # Not translated (e.g. 'time', flexibility) or nothing reads it
                continue
            for param_id, value in strategy(self, parameters, observation_value, moment).items():
                if value is None:
                    continue
                generated = isinstance(value, GeneratedValue)
                if generated:
                    value = value.value
                entity_id = parameters[param_id]["entity_id"]
                by_entity.setdefault(entity_id, {})[param_id] = {
                    "parameter_type_id": self._entities[entity_id]["parameters"][param_id]["parameter_type_id"],
                    "values": [{"timestamp": timestamp, "value": value}]
                }
                if generated:
                    by_entity[entity_id][param_id]["generated"] = True

        result: Dict[str, Dict[str, Any]] = {}
        for entity_id, parameters in by_entity.items():
            entity_parameters = self._entities[entity_id].get("parameters", {})
            parameters = self.convert_to_schema_units(parameters)
            parameters = self.parameters_validation(parameters, entity_parameters, PARAMETER_TYPE_EXPECTED_TYPES, entity_id)
            if parameters:
                result.update(self._message_creator(
                    parameters, entity_id, self._entities[entity_id].get("entity_type_id"), timestamp))

        if not result:
            self._logger.debug(f"{self._LOG_PREFIX} No correct data in this message.")
        return result

    @register_observation_strategy("charging.session")
    def _adapt_charging_sessions(
        self,
        parameters: Dict[str, Dict[str, Any]],
        value: Any,
        moment: datetime.datetime
    ) -> Dict[str, Any]:
        """The power and the user of each charger of the environment, from the sessions of the message.

        Expected Input Arguments:
        -------------------------
        - parameters: the parameters of the environment that read 'charging.session' (see `_parameters`), the power and
          the user of each charger:
            {"evc01_power_in_total": {"entity_id": "EVC01", "match_key": "AC000001_1", "field": "power", "validity": timedelta(seconds=45)},
             "evc01_connected_vehicle": {"entity_id": "EVC01", "match_key": "AC000001_1", "field": "user.id", "validity": timedelta(0)},
             "evc02_power_in_total": {"entity_id": "EVC02", "match_key": "AC000002_1", "field": "power", "validity": timedelta(seconds=45)}}
        - value: the 'charging.session' of the message, the sessions in progress. It is [] if no charger is charging.
            [{"id": "s1", "serialnumber": "AC000001", "user.id": "u1", "plug": 1, "power": 7.4, ...}]
        - moment: the time of the message, a date and time with timezone.

        Expected Output Structure:
        --------------------------
        For each parameter, its value. EVC01 is charging, EVC02 is not, and its last session is not valid anymore:
            {"evc01_power_in_total": 7.4,
             "evc01_connected_vehicle": "u1",
             "evc02_power_in_total": GeneratedValue(0.0)}
        - The power (float, kW) is the one of the session. If the charger has no session, or the power of its session is
          not a number (logged), it is the power of its last session while it is valid, or ABSENT_CHARGER_POWER_KW
          otherwise, both as a `GeneratedValue`. So every charger of the environment has a power in every message.
        - The user (text) always goes with the power, from the same session. If the power is the one of the session, the
          user is its 'user.id'. If the power was replaced by the one of the last session, so is the user, as a
          `GeneratedValue` (the 'user.id' of the message is not used). None if that session has no user.
        - A session of a charger that is not in the environment is ignored, with a warning (once for each charger).
        - An empty dictionary if 'charging.session' is not a list (logged).
        """
        sessions = self._sessions(value)
        if sessions is None:
            return {}

        # The parameters of each charger, by field: {"AC000001_1": {"power": "evc01_power_in_total", "user.id": "evc01_..."}}
        chargers: Dict[str, Dict[str, str]] = {}
        for param_id, spec in parameters.items():
            chargers.setdefault(spec["match_key"], {})[spec["field"]] = param_id

        # A session of a charger that is not in the environment is ignored, but it is logged (once for each charger), as it
        # may be a charger that is missing from the environment, or a wrong 'match_key'
        with self._last_session_lock:
            unknown = [key for key in sessions if key not in chargers and key not in self._unknown_chargers_logged]
            self._unknown_chargers_logged.update(unknown)
        for key in unknown:
            self._logger.warning(
                f"{self._LOG_PREFIX} The message has a session of the charger '{key}', which is not in the environment, so it is "
                f"ignored."
            )

        values: Dict[str, Any] = {}
        for match_key, fields in chargers.items():
            # The validity of the last session is the one of the parameter of the power of the charger
            power_param = fields.get("power")
            validity = parameters[power_param]["validity"] if power_param else datetime.timedelta(0)

            power, user = self._charger_state(match_key, power_param or match_key, sessions.get(match_key), validity, moment)
            if "power" in fields:
                values[fields["power"]] = power
            if "user.id" in fields:
                values[fields["user.id"]] = user
        return values

    @register_observation_strategy("pv.production")
    def _adapt_pv_production(
        self,
        parameters: Dict[str, Dict[str, Any]],
        value: Any,
        moment: datetime.datetime
    ) -> Dict[str, Any]:
        """The production of the PV, divided equally between the parameters that read it.

        The message has one production for the whole installation, and it does not say how much each PV produces. If the
        environment has more than one PV parameter, each one gets its share: the production divided by the number of
        parameters. With a single one, it gets all of it.

        Expected Input Arguments:
        -------------------------
        - parameters: the parameters of the environment that read 'pv.production' (see `_parameters`):
            {"pv01_power_out_total": {"entity_id": "PV01", "match_key": "", "field": None, "validity": timedelta(0)},
             "pv02_power_out_total": {"entity_id": "PV02", "match_key": "", "field": None, "validity": timedelta(0)}}
        - value: the 'pv.production' of the message, the production of the installation: 12.5
        - moment: the time of the message (not used).

        Expected Output Structure:
        --------------------------
        {"pv01_power_out_total": 6.25, "pv02_power_out_total": 6.25}
        The share (float, kW) of each parameter. If the production is not a number (logged), None in all of them.
        """
        production = self._number(value, ", ".join(parameters), "pv.production")
        if production is None:
            return {param_id: None for param_id in parameters}
        return {param_id: production / len(parameters) for param_id in parameters}

    @register_observation_strategy("battery.soc")
    def _adapt_battery_soc(
        self,
        parameters: Dict[str, Dict[str, Any]],
        value: Any,
        moment: datetime.datetime
    ) -> Dict[str, Any]:
        """The state of charge of the battery, for each parameter that reads it.

        Expected Input Arguments:
        -------------------------
        - parameters: the parameters of the environment that read 'battery.soc' (see `_parameters`):
            {"b01_soc": {"entity_id": "B01", "match_key": "", "field": None, "validity": timedelta(0)}}
        - value: the 'battery.soc' of the message, the state of charge of the battery in %: 50.0
        - moment: the time of the message (not used).

        Expected Output Structure:
        --------------------------
        {"b01_soc": 50.0}
        The state of charge (float, %, as the message gives it: the conversion to the unit of the schema is done later)
        of each parameter, or None if it is not a number (logged).
        """
        return {param_id: self._number(value, param_id, "battery.soc") for param_id in parameters}

    @register_observation_strategy("meter.values")
    def _adapt_meter_values(
        self,
        parameters: Dict[str, Dict[str, Any]],
        value: Any,
        moment: datetime.datetime
    ) -> Dict[str, Any]:
        """The phase (or total) of each meter of the environment, from the readings of the message.

        Expected Input Arguments:
        -------------------------
        - parameters: the parameters of the environment that read 'meter.values' (see `_parameters`), each one with the
          meter it reads in its 'match_key' and the field of the reading:
            {"gr01_power_in_l1": {"entity_id": "GR01", "match_key": "PT", "field": "l1", "validity": timedelta(0)},
             "gr01_power_in_total": {"entity_id": "GR01", "match_key": "PT", "field": "l123", "validity": timedelta(0)},
             "gr02_power_in_l1": {"entity_id": "GR02", "match_key": "PT2", "field": "l1", "validity": timedelta(0)}}
        - value: the 'meter.values' of the message, one reading for each meter:
            [{"id": "PT", "l1": 14.0, "l2": 14.0, "l3": 14.0, "l123": 42.0}]
        - moment: the time of the message (not used).

        Expected Output Structure:
        --------------------------
        {"gr01_power_in_l1": 14.0, "gr01_power_in_total": 42.0}
        The power (float, kW) of the field of the meter of each parameter. A parameter whose meter is not in the message
        (here "PT2") is not in the dictionary, and one whose field is missing or is not a number (logged) has None.
        An empty dictionary if 'meter.values' is not a list (logged).
        """
        meters = self._meters(value)
        if meters is None:
            return {}

        values: Dict[str, Any] = {}
        for param_id, spec in parameters.items():
            meter = meters.get(spec["match_key"])
            if meter:
                values[param_id] = self._number(meter.get(spec["field"]), param_id, f"meter '{spec['match_key']}' {spec['field']}")
        return values

    def _number(self, value: Any, param_id: str, what: str, then: str = "so it is not sent") -> Optional[float]:
        """The value as a float, or None if it is missing. A value that is not a number is logged (saying what happens
        then, `then`) and also gives None."""
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            self._logger.warning(f"{self._LOG_PREFIX} Parameter '{param_id}': {what} is not a number ({value!r}), {then}.")
            return None
        return float(value)

    def _charger_state(
        self,
        match_key: str,
        name: str,
        session: Optional[dict],
        validity: datetime.timedelta,
        moment: datetime.datetime
    ) -> Tuple[Any, Any]:
        """The power and the user of a charger: the ones of its session or, if it has none in the message (or its power
        is not a number), the ones of its last session while they are valid.

        - A charger with a session with a valid power: its power and its user, which become its last session with the
          time of the message.
        - Otherwise (no session, or the power of the session is not a number, which is logged): the power and the user of
          its last session, if the message is at most `validity` after the one they came in. If it never had a session,
          or the last one is no longer valid, ABSENT_CHARGER_POWER_KW and no user. These are `GeneratedValue`, as they
          are not what the message says.

        The power and the user returned are always from the same message, and the same goes for the last session: they are
        kept together and used together (when the power of a session is not valid, its user is not used either). A
        message older than the last session of a charger does not replace it. The whole "read, decide, write" is done
        holding the lock, because messages can be translated at the same time.

        Args:
            match_key (str): The charger, "<serialnumber>_<plug>".
            name (str): What to call the charger in the logs (the id of its power parameter).
            session (dict, optional): The session of the charger in the message, if it has one.
            validity (datetime.timedelta): For how long its last session is used.
            moment (datetime.datetime): The time of the message.

        Returns:
            Tuple[Any, Any]: The power (kW) and the user of the charger. A `GeneratedValue` if it is not from the message,
                and the user is None if there is none.
        """
        with self._last_session_lock:
            last = self._last_session.get(match_key)

            if session is not None:
                power = self._number(session.get("power"), name, "power", then="so the last session is used instead")
                if power is not None:
                    user = session.get("user.id")
                    user = str(user).strip() if user is not None and str(user).strip() else None
                    if last is None or moment >= last["time"]:
                        self._last_session[match_key] = {"power": power, "vehicle": user, "time": moment}
                    return power, user

            if last is not None and moment - last["time"] <= validity:
                self._logger.debug(
                    f"{self._LOG_PREFIX} Parameter '{name}': using the last session of the charger, "
                    f"{last['power']} kW and vehicle {last['vehicle']!r}, from {moment - last['time']} ago."
                )
                return GeneratedValue(last["power"]), (None if last["vehicle"] is None else GeneratedValue(last["vehicle"]))
            return GeneratedValue(ABSENT_CHARGER_POWER_KW), None

    def _decode_payload(self, message: Union[dict, bytes, str]) -> Optional[Dict[str, Any]]:
        """Returns the payload of the envelope as a dictionary, or None (and logs why) if it cannot be used."""
        try:
            if isinstance(message, (bytes, bytearray, str)):
                message = json.loads(message if isinstance(message, str) else message.decode("utf-8"))
            payload = message.get("payload") if isinstance(message, dict) else None
            if isinstance(payload, (bytes, bytearray, str)):
                payload = json.loads(payload if isinstance(payload, str) else payload.decode("utf-8"))
        except ValueError as err:
            self._logger.error(f"{self._LOG_PREFIX} Failed to decode the message: {err}")
            return None

        if not isinstance(payload, dict):
            self._logger.warning(f"{self._LOG_PREFIX} Skipping message whose payload is not a JSON object.")
            return None
        return payload

    def _moment(self, observation_time: Any, now_dt: datetime.datetime) -> datetime.datetime:
        """Converts the 'time' of the observation (ISO 8601, e.g. "2026-12-10T20:00:00.511Z") to a date and time with
        timezone. If it is missing or invalid (logged), the time the message arrived, `now_dt`, is used."""
        if not isinstance(observation_time, str) or not observation_time.strip():
            self._logger.warning(f"{self._LOG_PREFIX} The message has no 'observation.time'. Using the time it arrived.")
            return now_dt
        text = observation_time.strip()
        try:
            moment = datetime.datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
        except ValueError:
            self._logger.warning(f"{self._LOG_PREFIX} Invalid 'observation.time': {text!r}. Using the time the message arrived.")
            return now_dt
        if moment.tzinfo is None:       # no timezone in the text: i-charging sends UTC
            moment = moment.replace(tzinfo=datetime.timezone.utc)
        return moment

    def _sessions(self, sessions: Any) -> Optional[Dict[str, dict]]:
        """The sessions of the message by charger, "<serialnumber>_<plug>". A 'charging.session' that is empty or null
        has no sessions. None (and a log) if it is not a list. With two sessions on a charger, the last one is kept."""
        if sessions is None:
            return {}
        if not isinstance(sessions, list):
            self._logger.warning(f"{self._LOG_PREFIX} Skipping message whose 'charging.session' is not a list.")
            return None

        by_charger: Dict[str, dict] = {}
        for session in sessions:
            if not isinstance(session, dict):
                continue
            key = f"{str(session.get('serialnumber', '')).strip()}_{session.get('plug')}"
            if key in by_charger:
                self._logger.warning(f"{self._LOG_PREFIX} Charger '{key}' has more than one session in the message. Keeping the last.")
            by_charger[key] = session
        return by_charger

    def _meters(self, meters: Any) -> Optional[Dict[str, dict]]:
        """The readings of the meters of the message by meter id. A message without the key 'meter.values' has no
        readings. None (and a log) if the key is not a list."""
        if meters is None:
            return {}
        if not isinstance(meters, list):
            self._logger.warning(f"{self._LOG_PREFIX} Skipping message whose 'meter.values' is not a list.")
            return None
        return {str(meter.get("id", "")).strip(): meter for meter in meters if isinstance(meter, dict)}
