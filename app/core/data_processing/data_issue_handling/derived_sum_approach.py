# --- Standard Library Imports ---
import math
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

# --- Internal Framework Imports ---
from app.core.data_processing.data_issue_handling.data_issue_handling_approach_base import DataIssueHandlingApproachBase
from app.core.utils.logger import LoggingUtils
from app.core.utils.time_utils import duration_to_seconds, parse_timestamp


class DerivedSumApproach(DataIssueHandlingApproachBase):
    """Builds the readings of a parameter that is the sum of other parameters.

    Which parameters it builds:
    The ones that the schema says are derived ('derived_from', a list of ids of other parameters) AND whose
    'temporal_behavior' is cumulative with "aggregation_operation" "sum": these are quantities that can be added (e.g.,
    energy). A derived parameter that is not like this (e.g., a state built by an Adapter) is not touched. A derived
    parameter that already has readings is not touched either.

    This approach must be the LAST one of the list 'data_issue_handling_approaches' (after the Frequency Harmonisation).
    At that point, the readings of each member are already placed in slots, filled and trimmed to the period, so adding
    them gives the value of the total in the period. The Missing Data approach has already flagged the members that
    are missing ("values": None, "generated": True).

    How the readings are added:
    1. The readings of all the members are put in a single list, sorted by timestamp.
    2. The list is gone through in order, and each reading is put in a group. A new group is started when the member of
       the reading is already in the group (it is a reading of the next round) or when the reading comes more than half
       of the periodicity of the total after the previous one (it is from another round).
       The timestamps of the readings of a round differ only by a few seconds, so this keeps each round in its group.
    3. Each group becomes ONE reading of the total: its value is the sum of the values of the group, and its timestamp is
       the one of the most recent reading of the group.
    Every reading of a member is added exactly once, so no value is lost or counted twice.

    The flag "generated" of the total is True if any member has no readings ("values": None or empty), or is flagged
    "generated": True. If no member has readings, the total has "values": None and "generated": True.

    Example (the total has a periodicity of 1 minute, so a group is closed after a gap of more than 30 seconds):
    ----------------------------------------------------------------------------------------------------------------
    Input:  "ch0": 10:01:03 -> 0.50 | "ch1": 10:01:05 -> 0.10 | "ch2": 10:01:07 -> 0.00 | "total": no readings
    Output: "total": [{"timestamp": "10:01:07", "value": 0.60}], "generated": False
    """

    _LOG_PREFIX: str = "Derived Sum Approach |"

    def __init__(self, environment: Dict[str, Any], frequency_seconds: float, logger: LoggingUtils) -> None:
        """Reads from the schema the parameters that are the sum of others.

        Expected `environment` Data Structure (the parts that are used):
        ---------------------------------------------------------------
        {
            "entities": {
                "GR03": {
                    "entity_type_id": "grid_meter",
                    "parameters": {
                        "energy_in_l1": {"parameter_type_id": "energy_in_l1", ...},
                        "energy_in_total": {
                            "parameter_type_id": "energy_in_total",
                            "derived_from": ["energy_in_l1", "energy_in_l2", "energy_in_l3"],
                            "temporal_behavior": {"cumulative": True, "periodicity": {"value": 1, "unit": "min"},
                                                  "aggregation_operation": "sum", ...},
                            "necessary": True
                        }
                    }
                }
            }
        }

        Args:
            environment (Dict[str, Any]): The environment, as returned by the Schema Storage. Only 'entities' is used.
            frequency_seconds (float): How often the data is processed, in seconds. It is used as the periodicity of a
                total that has none.
            logger (LoggingUtils): Logger of the environment.

        Raises:
            ValueError: If the environment has no entities, or the periodicity of a total cannot be read.
        """
        super().__init__(environment, frequency_seconds, logger)

        # --- Guard Clause 1: the environment must have its entities ---
        entities = environment.get("entities")
        if not isinstance(entities, dict) or not entities:
            raise ValueError(f"{self._LOG_PREFIX} Initialization error: the environment has no 'entities'.")

        # The entity of each parameter. The ids of the parameters are unique in an environment, and the members of a
        # total can be in other entities.
        # Example: {"energy_in_l1": "GR03", "energy_in_total": "GR03"}
        entity_of: Dict[str, str] = {}
        for entity_id, entity in entities.items():
            for parameter_id in (entity.get("parameters") or {}) if isinstance(entity, dict) else {}:
                entity_of[parameter_id] = entity_id

        # The totals to build, taken from the schema once, here.
        # Example: [{"entity_id": "GR03", "parameter_id": "energy_in_total", "parameter_type_id": "energy_in_total",
        #            "necessary": True, "members": ["energy_in_l1", "energy_in_l2", "energy_in_l3"],
        #            "max_gap_seconds": 30.0}]
        self._totals: List[Dict[str, Any]] = []
        for entity_id, entity in entities.items():
            parameters = entity.get("parameters") if isinstance(entity, dict) else None
            for parameter_id, parameter in (parameters or {}).items():
                if not isinstance(parameter, dict):
                    continue
                members = parameter.get("derived_from")
                behavior = parameter.get("temporal_behavior")

                # Only the derived parameters that are a cumulative sum can be added
                if (
                    not isinstance(members, list) or not members
                    or not isinstance(behavior, dict)
                    or behavior.get("cumulative") is not True
                    or behavior.get("aggregation_operation") != "sum"
                ):
                    continue

                periodicity = behavior.get("periodicity")
                periodicity_seconds = (
                    duration_to_seconds(periodicity, f"periodicity of '{parameter_id}'")
                    if periodicity is not None else frequency_seconds
                )
                self._totals.append({
                    "entity_id": entity_id,
                    "parameter_id": parameter_id,
                    "parameter_type_id": parameter.get("parameter_type_id"),
                    "necessary": parameter.get("necessary") is True,
                    "members": [(member_id, entity_of.get(member_id)) for member_id in members],
                    "max_gap_seconds": periodicity_seconds / 2
                })

    def handle(self, data: Dict[str, Dict[str, Any]], period_end: datetime) -> Dict[str, Dict[str, Any]]:
        """Builds the readings of the totals that have none, as the sum of the readings of their members.

        Expected Input Structure:
        -------------------------
        data = {
            "GR03": {
                "entity_type_id": "grid_meter",
                "parameters": {
                    "energy_in_l1": {"parameter_type_id": "energy_in_l1", "generated": False,
                                     "values": [{"timestamp": "2026-01-01 10:01:03 +0000", "value": 0.50}]},
                    "energy_in_l2": {"parameter_type_id": "energy_in_l2", "generated": False,
                                     "values": [{"timestamp": "2026-01-01 10:01:05 +0000", "value": 0.10}]},
                    "energy_in_l3": {"parameter_type_id": "energy_in_l3", "generated": True, "values": None},
                    "energy_in_total": {"parameter_type_id": "energy_in_total", "generated": True, "values": None}
                },
                "timestamp": "2026-01-01 10:01:15 +0000"
            }
        }

        Expected Output Structure:
        --------------------------
        The same structure, with the total built (it has "generated": True because "energy_in_l3" has no readings):
        "energy_in_total": {"parameter_type_id": "energy_in_total", "generated": True,
                            "values": [{"timestamp": "2026-01-01 10:01:05 +0000", "value": 0.60}]}

        Args:
            data (Dict[str, Dict[str, Any]]): The data of the period, already treated by the earlier approaches.
            period_end (datetime): The end of the period. This approach does not use it.

        Returns:
            Dict[str, Dict[str, Any]]: The data with the totals built. It is the same dictionary that was received,
                changed.
        """
        for total in self._totals:
            entity = data.get(total["entity_id"])

            # --- Guard Clause: an entity that is not in the data (even after the Missing Data approach) has nowhere
            # to put the total ---
            if not isinstance(entity, dict):
                continue
            parameters = entity.setdefault("parameters", {})
            existing = parameters.get(total["parameter_id"])

            # --- Guard Clause: a total that already has readings is not changed ---
            if isinstance(existing, dict) and existing.get("values"):
                continue

            readings, generated = self._collect_member_readings(data, total)

            if not readings:
                # Nothing to add. A total that the Missing Data approach left with None is flagged. A total that is not
                # in the data is only added (as None) if it is necessary, as the Missing Data approach does.
                if isinstance(existing, dict):
                    existing["generated"] = True
                elif total["necessary"]:
                    parameters[total["parameter_id"]] = {
                        "parameter_type_id": total["parameter_type_id"], "values": None, "generated": True
                    }
                continue

            built = {
                "parameter_type_id": total["parameter_type_id"],
                "values": self._sum_by_rounds(readings, total["max_gap_seconds"]),
                "generated": generated
            }
            if isinstance(existing, dict):
                existing.update(built)
            else:
                parameters[total["parameter_id"]] = built

        return data

    def _collect_member_readings(
            self, data: Dict[str, Dict[str, Any]], total: Dict[str, Any]
    ) -> Tuple[List[Tuple[datetime, str, str, float]], bool]:
        """Collects the readings of the members of a total, and tells if any member is missing or generated.

        A reading that cannot be used (no valid timestamp, or a value that is not a number) is not collected, and it
        makes the total "generated", as something that was received is not in the sum.

        Args:
            data (Dict[str, Dict[str, Any]]): The data of the period.
            total (Dict[str, Any]): The total, as saved in `__init__`.

        Returns:
            Tuple[List[Tuple[datetime, str, str, float]], bool]: The readings, each one as (moment, id of the member,
                timestamp as it arrived, value), and True if the total must be flagged as generated.
        """
        readings: List[Tuple[datetime, str, str, float]] = []
        generated = False

        for member_id, member_entity_id in total["members"]:
            member_entity = data.get(member_entity_id) if member_entity_id else None
            member = (member_entity or {}).get("parameters", {}).get(member_id)
            member_values = member.get("values") if isinstance(member, dict) else None

            # A member that is not in the data, or has no readings, or is flagged: the sum is not made of real data only
            if not member_values or (isinstance(member, dict) and member.get("generated") is True):
                generated = True
            for reading in member_values or []:
                try:
                    moment = parse_timestamp(reading["timestamp"])
                    value = reading["value"]
                except (KeyError, TypeError, ValueError):
                    generated = True
                    continue
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                    generated = True
                    continue
                readings.append((moment, member_id, reading["timestamp"], value))

        return readings, generated

    @staticmethod
    def _sum_by_rounds(
            readings: List[Tuple[datetime, str, str, float]], max_gap_seconds: float
    ) -> List[Dict[str, Any]]:
        """Adds the readings of the members, one group for each round, and returns one reading for each group.

        Example (max_gap_seconds 30):
        -----------------------------
        ch0 10:01:03 0.5 | ch1 10:01:05 0.1 | ch2 10:01:07 0.0 | ch0 10:02:03 0.4 | ch1 10:02:05 0.2
        -> [{"timestamp": "10:01:07", "value": 0.6}, {"timestamp": "10:02:05", "value": 0.6}]

        Args:
            readings (List[Tuple[datetime, str, str, float]]): The readings, each one as (moment, id of the member,
                timestamp as it arrived, value). In any order.
            max_gap_seconds (float): The longest time between two readings of the same group.

        Returns:
            List[Dict[str, Any]]: One reading for each group, in time order: the timestamp of the most recent reading
                of the group, and the sum of the values.
        """
        # Sorts only by the moment, so that two readings with the same moment are never compared with each other
        ordered = sorted(readings, key=lambda reading: reading[0])

        groups: List[List[Tuple[datetime, str, str, float]]] = []
        for reading in ordered:
            current = groups[-1] if groups else None
            if (
                current is None
                or any(member_id == reading[1] for _, member_id, _, _ in current)
                or (reading[0] - current[-1][0]).total_seconds() > max_gap_seconds
            ):
                groups.append([reading])
            else:
                current.append(reading)

        # 'fsum' adds without the small errors that adding decimal numbers one by one can build up
        return [
            {"timestamp": group[-1][2], "value": math.fsum(value for _, _, _, value in group)}
            for group in groups
        ]
