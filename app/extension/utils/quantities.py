"""Energy and power in the message of the EnergAIze algorithm.

Every parameter of energy (e.g., 0.0037 kWh in 15 seconds) has a power parameter next to it, with the same energy as
power (the energy spread over the hours of the interval that it covers: 0.0037 kWh in 15 seconds is 0.897 kW).

The power parameter is declared in the environment, like any other, and says in 'derived_from' (a list of ids) which
energy it comes from, or which energies, if it is the sum of several (e.g., the total of a meter whose total of energy
is itself a sum of its three phases: its power derives from the energy of each phase, as a derived parameter cannot
derive from another derived one):

    "tefhr":       {"parameter_type_id": "energy_out_total", "measurement_unit": "kWh", "temporal_behavior": {...}},
    "tefhr_power": {"parameter_type_id": "power_out_total",  "measurement_unit": "kW",   "derived_from": ["tefhr"]}

In the message it is a parameter like any other (it has 'parameter_type_id', 'original_values', 'final_values',
'measurement_unit', 'aggregation_method' and 'generated'), plus 'derived_from', as the environment says:

    "tefhr_power": {"parameter_type_id": "power_out_total", "derived_from": ["tefhr"],
                    "final_values": [{..., "value": 0.897}], "measurement_unit": "kW",
                    "aggregation_method": "average", ...}

The derived data and the totals of the community are not in the environment (they are calculated), so their power is
added by the code that calculates them, with the key of the datum plus "_power" (see `power_name`).

This is the only place that knows the formula, so that the Data Derivation Logic (which builds the power parameters and
the power of the derived data) and the REC Bridge Adapter (the power of the community) agree.
"""

# --- Standard Library Imports ---
from typing import Any, Dict, List, Optional

# --- Internal Framework Imports ---
from app.core.utils.time_utils import parse_timestamp
from app.core.utils.unit_utils import convert, unit_family

ENERGY_UNIT: str = "kWh"
POWER_UNIT: str = "kW"

# What is added to the id of a parameter (or of a derived datum) to name its power twin
POWER_SUFFIX: str = "_power"

# The aggregation_method of the power when the energy was SUMMED over the interval: the power is the average over it.
# Any other method (or none) is the same for both.
_POWER_AGGREGATION: Dict[str, str] = {"sum": "average"}


def is_energy_unit(unit: Any) -> bool:
    """Tells if a measurement unit is a unit of energy (e.g., "kWh", "Wh").

    Example: is_energy_unit("Wh") -> True; is_energy_unit("%") -> False; is_energy_unit(None) -> False.
    """
    return unit_family(unit) == "energy"


def power_name(name: str) -> str:
    """The name of the power that comes from an energy: 'energy' becomes 'power', or '_power' is added to the name.

    It is used for the types of the parameters, and for the keys of the derived data and of the community.

    Example: "energy_in_total" -> "power_in_total"; "solar_energy_prediction" -> "solar_power_prediction";
             "solar_generation" -> "solar_generation_power".
    """
    return name.replace("energy", "power") if "energy" in name else name + POWER_SUFFIX


def power_aggregation_method(energy_aggregation_method: Optional[str]) -> Optional[str]:
    """The 'aggregation_method' of the power that comes from an energy with that 'aggregation_method'.

    Example: "sum" -> "average"; "last_value" -> "last_value"; None -> None.
    """
    if energy_aggregation_method is None:
        return None
    return _POWER_AGGREGATION.get(energy_aggregation_method, energy_aggregation_method)


def energy_to_power(
        intervals: Optional[List[Any]], unit: Any, power_unit: Any = POWER_UNIT
) -> Optional[List[Dict[str, Any]]]:
    """Turns values of energy into values of power (in kW by default): the energy divided by the hours of its interval.

    Each item keeps its interval. The value of an item that cannot be converted (not a number, a unit that is not of
    energy, an interval without length) is None, so that the list has the same items as the energy.

    Example: [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
        "value": 0.0037375}], "kWh" -> the same interval with "value": 0.897 (0.0037375 kWh / (15 / 3600) h).
        500 "Wh" in 1 hour -> 0.5 kW.

    Args:
        intervals (Optional[List[Any]]): The values, each one a dictionary with "period_start", "period_end" and
            "value". None means that there is no data, and None is returned.
        unit (Any): The unit of the values (e.g., "kWh"). None is taken as kWh.
        power_unit (Any): The unit that the power must have (e.g., "kW" or "W"). None is taken as kW.

    Returns:
        Optional[List[Dict[str, Any]]]: The same items with the value in kW, or None if there are no values.
    """
    if not isinstance(intervals, list):
        return None
    power: List[Dict[str, Any]] = []
    for item in intervals:
        item = item if isinstance(item, dict) else {}
        value: Any = None
        try:
            hours = (parse_timestamp(item["period_end"]) - parse_timestamp(item["period_start"])).total_seconds() / 3600
            energy = item.get("value")
            if hours > 0 and isinstance(energy, (int, float)) and not isinstance(energy, bool):
                kwh = energy if unit is None else convert(energy, unit, ENERGY_UNIT)
                # The 15 digits that a decimal number can hold remove the tiny error of the division.
                value = float(f"{kwh / hours:.15g}")
                if power_unit is not None and power_unit != POWER_UNIT:
                    value = convert(value, POWER_UNIT, power_unit)
        except (KeyError, TypeError, ValueError):
            value = None
        power.append({"period_start": item.get("period_start"), "period_end": item.get("period_end"), "value": value})
    return power


def is_power_twin(parameter_schema: Any, source_schema: Any) -> bool:
    """Tells if a parameter of the environment is the power of an energy parameter of the same entity.

    It is when its unit is of power and it derives from a parameter whose unit is of energy.

    Example: ({"measurement_unit": "kW", "derived_from": ["tefhr"]}, {"measurement_unit": "kWh"}) -> True;
             ({"measurement_unit": "kW", "derived_from": ["tefhr"]}, {"measurement_unit": "%"}) -> False.
    """
    return (
        isinstance(parameter_schema, dict) and isinstance(source_schema, dict)
        and unit_family(parameter_schema.get("measurement_unit")) == "power"
        and is_energy_unit(source_schema.get("measurement_unit"))
    )


def _sum_by_interval(lists: List[Optional[List[Dict[str, Any]]]]) -> Optional[List[Dict[str, Any]]]:
    """Adds, item by item, the values of power of several parameters that cover the same intervals.

    Two items are the same if they have the same interval (and, when a parameter has several items with the same
    interval, if they are the same one in the order of that interval: the first with the first, and so on). The value of
    the result is the sum of the values that are numbers, or None if there is none. A list that is None (no data) adds
    nothing. With only one list, the result is that list.

    Example: [[{"period_start": "s", "period_end": "e", "value": 1.0}], [{"period_start": "s", "period_end": "e",
        "value": 2.5}], None] -> [{"period_start": "s", "period_end": "e", "value": 3.5}].

    Returns:
        Optional[List[Dict[str, Any]]]: The sum, or None if all the lists are None.
    """
    present = [items for items in lists if items is not None]
    if not present:
        return None
    totals: Dict[tuple, Dict[str, Any]] = {}
    for items in present:
        occurrences: Dict[tuple, int] = {}
        for item in items:
            interval = (item.get("period_start"), item.get("period_end"))
            key = interval + (occurrences.get(interval, 0),)
            occurrences[interval] = occurrences.get(interval, 0) + 1
            total = totals.setdefault(key, {"period_start": interval[0], "period_end": interval[1], "value": None})
            value = item.get("value")
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                total["value"] = value if total["value"] is None else float(f"{total['value'] + value:.15g}")
    return list(totals.values())


def power_twin(sources: List[Dict[str, Any]], twin_schema: Dict[str, Any], incomplete: bool = False) -> Dict[str, Any]:
    """Builds the power parameter of the message from the energy parameters of the message that it derives from.

    The type, the unit and 'derived_from' are the ones that the environment says for the power parameter. It has the
    same intervals as the energy, and its 'original_values' and 'final_values' are the ones of the energy, as power. If
    it derives from several energies (e.g., the total of a meter that is the sum of its three phases), the powers are
    added interval by interval. The unit of each energy and the one of the power can be any of their family (e.g., "Wh"
    and "W").

    The 'aggregation_method' is the one of the first energy that has it ('sum' becomes 'average'). 'generated' is True
    if any energy is generated, or if some energy that it derives from is not in the message (`incomplete`), or has no
    values while another has.

    Example: sources [phase 1: {"final_values": [{"period_start": "s", "period_end": "e", "value": 0.0037375}],
        "measurement_unit": "kWh", "aggregation_method": "sum", "generated": False, ...}, phase 2: the same with 0.001],
        twin_schema {"parameter_type_id": "power_in_total", "measurement_unit": "kW", "derived_from": ["l1", "l2"]}
        -> {"parameter_type_id": "power_in_total", "derived_from": ["l1", "l2"], "original_values": [...],
        "final_values": [{"period_start": "s", "period_end": "e", "value": 1.1665}], "measurement_unit": "kW",
        "aggregation_method": "average", "generated": False}  (0.897 kW + 0.24 kW).

    Args:
        sources (List[Dict[str, Any]]): The energy parameters of the message that are there, in the order of
            'derived_from'.
        twin_schema (Dict[str, Any]): The power parameter, as it is in the environment.
        incomplete (bool): True if some energy of 'derived_from' is not in the message.

    Returns:
        Dict[str, Any]: The power parameter of the message.
    """
    power_unit = twin_schema.get("measurement_unit")

    def as_power(key: str) -> Optional[List[Dict[str, Any]]]:
        return _sum_by_interval([
            energy_to_power(source.get(key), source.get("measurement_unit"), power_unit) for source in sources
        ])

    # Data is missing if some energy is not there, or has no values while another one has
    has_values = [source.get("final_values") is not None for source in sources]
    missing = incomplete or (any(has_values) and not all(has_values))
    return {
        "parameter_type_id": twin_schema.get("parameter_type_id"),
        "derived_from": list(twin_schema.get("derived_from") or []),
        "original_values": as_power("original_values"),
        "final_values": as_power("final_values"),
        "measurement_unit": power_unit,
        "aggregation_method": next(
            (power_aggregation_method(source["aggregation_method"]) for source in sources
             if source.get("aggregation_method") is not None), None
        ),
        "generated": missing or any(bool(source.get("generated", False)) for source in sources)
    }


def power_datum(datum: Dict[str, Any]) -> Dict[str, Any]:
    """Builds the power twin of a derived datum or of a total of the community (they have 'values', not 'final_values').

    Example: {"values": [{"period_start": "s", "period_end": "e", "value": 0.12}], "measurement_unit": "kWh",
        "aggregation_method": "sum", "generated": False} -> {"values": [{"period_start": "s", "period_end": "e",
        "value": 28.8}], "measurement_unit": "kW", "aggregation_method": "average", "generated": False}
    (a total of the community has no 'aggregation_method': then the twin has none either).
    """
    twin: Dict[str, Any] = {
        "values": energy_to_power(datum.get("values"), datum.get("measurement_unit")),
        "measurement_unit": POWER_UNIT
    }
    if "aggregation_method" in datum:
        twin["aggregation_method"] = power_aggregation_method(datum["aggregation_method"])
    twin["generated"] = bool(datum.get("generated", False))
    return twin
