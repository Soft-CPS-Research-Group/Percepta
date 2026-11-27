# --- Standard Library Imports ---
import math
from fractions import Fraction
from typing import Any, Callable, Dict, Optional, Tuple

# The families of units that can be converted into each other, and how much each unit is worth, counted in the base unit
# of its family (the one that is worth 1). Only the units of the same family can be converted.
# Example: in "power", "W" is worth 1/1000 of the base unit "kW", and "MW" is worth 1000 of it. So 1 MW = 1000 kW =
# 1 000 000 W.
# A unit does not have to be a power of ten of the base unit. Example: a watt-minute ("Wmin") is 1/60 of a watt-hour, so
# it is worth 1/60 000 of the base unit "kWh".
# The values are fractions (not decimal numbers), so that a conversion does not add the tiny errors of decimal numbers
# (e.g., 0.001 or 1/60 cannot be written exactly).
# The names are compared without caring about upper or lower case, and without spaces around them (e.g., "kwh" is the
# same unit as "kWh").
_FAMILIES: Dict[str, Dict[str, Fraction]] = {
    "power": {"w": Fraction(1, 1000), "kw": Fraction(1), "mw": Fraction(1000)},
    "energy": {
        "wmin": Fraction(1, 60000),         # Watt-minute: the energy of one watt during one minute
        "wh": Fraction(1, 1000),
        "kwh": Fraction(1),
        "mwh": Fraction(1000),
    },
    "price": {"€/kwh": Fraction(1), "€/mwh": Fraction(1, 1000)},
    # "ratio" is a proportion from 0 to 1, "%" is the same from 0 to 100
    "proportion": {"%": Fraction(1, 100), "ratio": Fraction(1)},
}


def _normalise(unit: Any) -> str:
    """Turns a unit into the form used to look it up: text, without spaces around it, in lower case.

    Args:
        unit (Any): The unit, e.g., "kWh".

    Returns:
        str: The unit in the lookup form, e.g., "kwh". It is an empty text if the unit is not a text.
    """
    return unit.strip().lower() if isinstance(unit, str) else ""


def unit_family(unit: Any) -> Optional[str]:
    """Tells the family of a unit.

    Args:
        unit (Any): The unit, e.g., "kWh".

    Returns:
        Optional[str]: "power", "energy", "price" or "proportion", or None if the unit is not one that can be converted
            (e.g., "Status").
    """
    name = _normalise(unit)
    for family, units in _FAMILIES.items():
        if name in units:
            return family
    return None


def _worths(from_unit: Any, to_unit: Any) -> Tuple[Fraction, Fraction]:
    """Finds how much two units that can be converted into each other are worth.

    Args:
        from_unit (Any): The unit of the value.
        to_unit (Any): The unit that the value must have.

    Returns:
        Tuple[Fraction, Fraction]: What each unit is worth in the base unit of its family (see `_FAMILIES`).

    Raises:
        ValueError: If a unit is not known, or the two units are not of the same family (e.g., "kW" and "kWh").
    """
    family = unit_family(from_unit)

    # --- Guard Clause 1: both units must be known ---
    if family is None or unit_family(to_unit) is None:
        raise ValueError(
            f"cannot convert from {from_unit!r} to {to_unit!r}: the units that can be converted are "
            f"{', '.join(sorted(name for units in _FAMILIES.values() for name in units))}."
        )

    # --- Guard Clause 2: both units must be of the same family ---
    if unit_family(to_unit) != family:
        raise ValueError(
            f"cannot convert from {from_unit!r} to {to_unit!r}: they are not the same kind of unit "
            f"({family} and {unit_family(to_unit)})."
        )

    return _FAMILIES[family][_normalise(from_unit)], _FAMILIES[family][_normalise(to_unit)]


def check_conversion(from_unit: Any, to_unit: Any) -> None:
    """Checks that a value in one unit can be converted into another. It converts nothing.

    Two units that are exactly the same text are always accepted, even if they are not convertible units (e.g., "Status" and
    "Status"): nothing needs to be converted.

    Args:
        from_unit (Any): The unit of the value.
        to_unit (Any): The unit that the value must have.

    Raises:
        ValueError: If the units are different and cannot be converted (see `_worths`).
    """
    if _same_text(from_unit, to_unit):
        return
    _worths(from_unit, to_unit)


def _same_text(first: Any, second: Any) -> bool:
    """Tells if two units are the same text (spaces around them are ignored, but upper and lower case count)."""
    return isinstance(first, str) and isinstance(second, str) and first.strip() == second.strip()


def build_converter(from_unit: Any, to_unit: Any) -> Callable[[Any], Any]:
    """Builds the function that converts a value from one unit to another.

    The function is built once (e.g., when an adapter starts) and used for every reading, so the units are checked
    only once. A conversion between units of the same family multiplies the value by how much one unit is worth in the
    other (see `_FAMILIES`).

    Example:
    --------
    convert = build_converter("Wh", "kWh")
    convert(45200.0)  ->  45.2
    convert = build_converter("€/MWh", "€/kWh")
    convert(84.0)     ->  0.084
    convert = build_converter("%", "ratio")
    convert(67.0)     ->  0.67          # a percentage (0 to 100) becomes a proportion (0 to 1)
    convert = build_converter("Wmin", "kWh")
    convert(60000.0)  ->  1.0           # a watt-minute is 1/60 of a watt-hour
    convert = build_converter("Status", "Status")
    convert("on")     ->  "on"          # same unit, the value is returned as it is

    Args:
        from_unit (Any): The unit of the value.
        to_unit (Any): The unit that the value must have.

    Returns:
        Callable[[Any], Any]: A function that receives a value (an int or a float) in `from_unit` and returns it in
            `to_unit`. A value that is not a number is returned as it is, and a bool is not a number.

    Raises:
        ValueError: If the units are different and cannot be converted (see `_worths`).
    """
    # Same unit: nothing to convert.
    if _same_text(from_unit, to_unit):
        return lambda value: value

    from_worth, to_worth = _worths(from_unit, to_unit)
    # How many units of `to_unit` one unit of `from_unit` is. Example: "Wh" -> "kWh": (1/1000) / 1 = 1/1000
    factor = from_worth / to_worth

    def convert(value: Any) -> Any:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return value
        if factor == 1:
            return value
        # A number that is not finite (nan, inf) cannot be a fraction, and there is nothing to convert in it.
        if isinstance(value, float) and not math.isfinite(value):
            return value

        # The product is worked out with fractions, so it is exact, and it is turned into a decimal number only at the
        # end: the number nearest to the real result (a decimal product like 45200 x 0.001 would add tiny errors).
        # Example: "Wh" -> "kWh": 45200 x 1/1000 = 45.2
        result = value * factor
        # A whole number stays whole when the result is whole (e.g., 3 kWh -> 3000 Wh).
        if isinstance(value, int) and result.denominator == 1:
            return int(result)
        # The 15 digits that a decimal number can hold: they remove the last tiny error that a value that already
        # arrives with one (e.g., 0.1 + 0.2) would carry into the result.
        return float(f"{float(result):.15g}")

    return convert


def convert(value: Any, from_unit: Any, to_unit: Any) -> Any:
    """Converts a value from one unit to another (see `build_converter`, which should be used for many values).

    Args:
        value (Any): The value, in `from_unit`.
        from_unit (Any): The unit of the value, e.g., "W".
        to_unit (Any): The unit that the value must have, e.g., "kW".

    Returns:
        Any: The value in `to_unit`. Example: convert(2500.0, "W", "kW") -> 2.5

    Raises:
        ValueError: If the units are different and cannot be converted.
    """
    return build_converter(from_unit, to_unit)(value)
