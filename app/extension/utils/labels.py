from enum import Enum
from typing import Any, Dict, Type

class Label(Enum):
    """Types of entities (devices and services) of an environment."""
    # Meter at the connection point to the grid (energy bought from / sold to the grid).
    GRID_METER = "grid_meter"
    # Photovoltaic panel (it only produces energy).
    PV_PANEL = "pv_panel"
    # Stationary battery (charges and discharges).
    BATTERY = "battery"
    # Electric vehicle charger (the charging point).
    ELECTRIC_VEHICLE_CHARGER = "ev_charger"
    # Electric vehicle (its own battery and charging flexibility).
    ELECTRIC_VEHICLE = "electric_vehicle"
    # Energy market (source of the energy price).
    ENERGY_MARKET = "energy_market"
    # Forecast service (predictions of consumption and solar production).
    FORECAST_SERVICE = "forecast_service"

class ParamLabel(Enum):
    """Types of parameters (the 'parameter_type_id' of the environment).

    Naming rule: <quantity>_<direction>_<scope>.
    - Direction: 'in' is energy/power going INTO the entity (consumption, charging, import from the grid),
      'out' is going OUT of it (production, discharging, export to the grid).
    - Scope: 'total' is the whole entity, 'l1', 'l2' and 'l3' are the three phases.
    An energy parameter (kWh) can have a power parameter (kW) next to it, declared in the environment with 'derived_from'
    and built from the energy (see utils/quantities.py). By convention its type is the one of the energy with 'energy'
    replaced by 'power', so each energy type has a power type.
    """
    # Energy price (e.g., EUR/kWh) from the energy market.
    ENERGY_PRICE = "energy_price"
    # Energy (kWh) going into the entity, per phase (L1, L2, L3) and in total.
    ENERGY_IN_L1 = "energy_in_l1"
    ENERGY_IN_L2 = "energy_in_l2"
    ENERGY_IN_L3 = "energy_in_l3"
    ENERGY_IN_TOTAL = "energy_in_total"
    # Energy (kWh) going out of the entity, per phase (L1, L2, L3) and in total.
    ENERGY_OUT_L1 = "energy_out_l1"
    ENERGY_OUT_L2 = "energy_out_l2"
    ENERGY_OUT_L3 = "energy_out_l3"
    ENERGY_OUT_TOTAL = "energy_out_total"
    # Power (kW) going into / out of the entity in total. Power twins of ENERGY_IN_TOTAL and ENERGY_OUT_TOTAL
    # (average power of the period), but also measured directly by devices that report power (e.g., the EV charger).
    POWER_IN_TOTAL = "power_in_total"
    POWER_OUT_TOTAL = "power_out_total"
    # Power (kW) going into the entity, per phase (twins of ENERGY_IN_L1/L2/L3).
    POWER_IN_L1 = "power_in_l1"
    POWER_IN_L2 = "power_in_l2"
    POWER_IN_L3 = "power_in_l3"
    # Power (kW) going out of the entity, per phase (twins of ENERGY_OUT_L1/L2/L3).
    POWER_OUT_L1 = "power_out_l1"
    POWER_OUT_L2 = "power_out_l2"
    POWER_OUT_L3 = "power_out_l3"
    # Predicted consumption / solar production as power (kW): the twins of the two energy predictions below.
    POWER_CONSUMPTION_PREDICTION = "power_consumption_prediction"
    SOLAR_POWER_PREDICTION = "solar_power_prediction"
    # Id of the vehicle connected to a charger (text); empty when no vehicle is connected.
    ELECTRIC_VEHICLE = "electric_vehicle"
    # State of charge of a battery, as a fraction (0 = empty, 1 = full).
    STATE_OF_CHARGE = "state_of_charge"
    # Whether a charging session is active at a charger (text). It is only used to decide which vehicle is
    # connected, it is not sent to the algorithm.
    SESSION_STATUS = "session_status"
    # Charging flexibility of a vehicle (estimated arrival/departure times and states of charge, charger and
    # mode). It is a structured value, so it has no entry in PARAMETER_TYPE_EXPECTED_TYPES.
    FLEXIBILITY = "flexibility"
    # Predicted consumption / solar production as energy (kWh) per period, from the forecast service.
    ENERGY_CONSUMPTION_PREDICTION = "energy_consumption_prediction"
    SOLAR_ENERGY_PREDICTION = "solar_energy_prediction"

class AggregationLabel(Enum):
    """How the readings of a period are reduced to one value (the 'aggregation_method' of the message)."""
    SUM = "sum"
    AVERAGE = "average"
    LAST_VALUE = "last_value"

class ActLabel(Enum):
    """Types of actuators (the 'actuator_type_id' of the environment)."""
    # Power setpoint (kW) WITH sign: positive = power into the device (charge), negative = out of it (discharge).
    # One command for the whole device, or one per phase. An entity uses the totals or the phases, never both.
    POWER_TOTAL = "power_total"
    POWER_L1 = "power_l1"
    POWER_L2 = "power_l2"
    POWER_L3 = "power_l3"
    # Power setpoint (kW) WITHOUT sign (value >= 0): for devices that have a separate command for each direction.
    # 'power_in_*' is the command that charges and 'power_out_*' the one that discharges; an entity has both of a scope.
    POWER_IN_TOTAL = "power_in_total"
    POWER_IN_L1 = "power_in_l1"
    POWER_IN_L2 = "power_in_l2"
    POWER_IN_L3 = "power_in_l3"
    POWER_OUT_TOTAL = "power_out_total"
    POWER_OUT_L1 = "power_out_l1"
    POWER_OUT_L2 = "power_out_l2"
    POWER_OUT_L3 = "power_out_l3"

# Python type the values of each parameter type must have. Types that are not here are not checked.
PARAMETER_TYPE_EXPECTED_TYPES: Dict[str, Type] = {
    ParamLabel.ENERGY_PRICE.value: float,
    ParamLabel.ENERGY_IN_L1.value: float,
    ParamLabel.ENERGY_IN_L2.value: float,
    ParamLabel.ENERGY_IN_L3.value: float,
    ParamLabel.ENERGY_IN_TOTAL.value: float,
    ParamLabel.ENERGY_OUT_L1.value: float,
    ParamLabel.ENERGY_OUT_L2.value: float,
    ParamLabel.ENERGY_OUT_L3.value: float,
    ParamLabel.ENERGY_OUT_TOTAL.value: float,
    ParamLabel.POWER_IN_TOTAL.value: float,
    ParamLabel.POWER_OUT_TOTAL.value: float,
    ParamLabel.POWER_IN_L1.value: float,
    ParamLabel.POWER_IN_L2.value: float,
    ParamLabel.POWER_IN_L3.value: float,
    ParamLabel.POWER_OUT_L1.value: float,
    ParamLabel.POWER_OUT_L2.value: float,
    ParamLabel.POWER_OUT_L3.value: float,
    ParamLabel.ELECTRIC_VEHICLE.value: str,
    ParamLabel.STATE_OF_CHARGE.value: float,
    ParamLabel.SESSION_STATUS.value: str,
}
