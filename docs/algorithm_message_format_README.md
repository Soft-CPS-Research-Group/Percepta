# Algorithm message format

`algorithm_message_format.json` is an example of the message of one period, sent to EnergAIze.

## Structure

```
{
  "period_start": ...,     The start of the period
  "period_end": ...,       The end of the period
  "entities": {...},       The data of the entities of the environment
  "derived_data": {...},   Data calculated from the entities
  "community": {...}       Data of the community as a whole (only when the installation is part of a REC)
}
```

### Period of the message and of the values

Every message has a `period_start` and a `period_end`: the start and the end of the period it refers to. The start is
`period_end - frequency`. The message is published after the grace period, so late readings can still enter it.

These two terms also appear in the lists of values of the message (`original_values`, `final_values` and `values`).
There, each item has its own `period_start` and `period_end`, and its value refers to the period between them:

```json
{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000", "value": 0.00874}
```

### `entities`

The data of each entity of the environment, by the id of the entity.

Each entity has its `entity_type_id` and its `parameters`.

```json
"entities": {
  "GR01": {
    "entity_type_id": "grid_meter",
    "parameters": {
      "gr01_energy_in_total": {
        "parameter_type_id": "energy_in_total",
        "original_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                             "value": 0.00437},
                            {"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                             "value": 0.00437000000025}],
        "final_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                          "value": 0.00874000000025}],
        "measurement_unit": "kWh",
        "aggregation_method": "sum",
        "generated": false
      },
      "gr01_power_in_total": {
        "parameter_type_id": "power_in_total",
        "derived_from": ["gr01_energy_in_total"],
        "original_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                             "value": 1.0488},
                            {"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                             "value": 1.04880000006}],
        "final_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
                          "value": 2.09760000006}],
        "measurement_unit": "kW",
        "aggregation_method": "average",
        "generated": false
      }
    }
  },
  "EM01": {
    "entity_type_id": "energy_market",
    "parameters": {
      "em01_energy_price": {
        "parameter_type_id": "energy_price",
        "original_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:34:15 +0000",
                             "value": 0.20789},
                            {"period_start": "2026-11-09 16:34:15 +0000", "period_end": "2026-11-09 16:49:15 +0000",
                             "value": 0.2318}, ...],
        "final_values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:34:15 +0000",
                          "value": 0.20789},
                         {"period_start": "2026-11-09 16:34:15 +0000", "period_end": "2026-11-09 16:49:15 +0000",
                          "value": 0.2318}, ...],
        "measurement_unit": "€/kWh",
        "aggregation_method": null,
        "generated": false
      }
    }
  }
}
```

Each parameter has:

| Field | Meaning                                                                                                              |
|---|----------------------------------------------------------------------------------------------------------------------|
| `parameter_type_id` | Type of the parameter (e.g., `energy_in_total`).                                                                     |
| `derived_from` | Only in the power of a parameter of energy (see below): a list with the id of the parameter of energy that it comes from (or the ids of the ones that are added). |
| `original_values` | The values after the Data Issue Handling approaches (e.g., missing data filled in) and before the Combination Logic. |
| `final_values` | The values after the Combination Logic.                                                                              |
| `measurement_unit` | Measurement unit of the values.                                                                                      |
| `aggregation_method` | How the Combination Logic combines the readings of the period into one value (e.g., `sum`, `average`, `last_value`). |
| `generated` | `true` if the values were not measured in the period (e.g., filled in).                                              |

When an entity sent no data and nothing could be filled in, `original_values` and `final_values` are `null`. `null`
means "no data", and it is not the same as `0.0`, which is a real value.

#### Energy and power

A parameter of **energy** (its `measurement_unit` is a unit of energy, e.g., `kWh` or `Wh`) can have a **power**
parameter next to it: another parameter, with the same fields as any other, that has the same energy as power. The power
is the energy divided by the hours of the interval that each value covers (`kW = kWh / hours`). For example, 0.00874 kWh
in 15 seconds is 0.00874 / (15 / 3600) = 2.0976 kW.

The power is **declared in the environment**, like any other parameter, with the energy that it comes from in
`derived_from` (a list of ids). It has no readings of its own, so it is built from the energy:

```json
"gr01_energy_in_total":       {"parameter_type_id": "energy_in_total", "measurement_unit": "kWh", "temporal_behavior": {...}},
"gr01_power_in_total": {"parameter_type_id": "power_in_total",  "measurement_unit": "kW",  "derived_from": ["gr01_energy_in_total"]}
```

A power that the environment does not declare is not in the message, and neither is the power of an energy that has no
data in the period.

The total of a meter whose total of energy is itself a sum of its three phases (a derived parameter) has its power
derived from the energy of each **phase**, because a derived parameter cannot derive from another derived one. The
powers of the phases are added:

```json
"power_in_total": {"parameter_type_id": "power_in_total", "measurement_unit": "kW",
                          "derived_from": ["energy_in_l1", "energy_in_l2", "energy_in_l3"]}
```

All the parameters of a `derived_from` of a power must be parameters of energy of the same entity. If one of the
energies is not in the message, or has no values while another one has, the power is the sum of the others and
`generated` is `true`.

| Field of the power | Value |
|---|---|
| id | The one of the environment. By convention, the id of the energy with `energy` replaced by `power` (e.g., `gr01_energy_in_total` and `gr01_power_in_total`), or with `_power` added if it has no `energy` (e.g., `tefhr` and `tefhr_power`). |
| `parameter_type_id` | The one of the environment. By convention, the type of the energy with `energy` replaced by `power` (see the table below). |
| `derived_from` | The one of the environment: a list with the id of the parameter of energy (or the ids of the parameters that are added). |
| `original_values` and `final_values` | The ones of the energy, as power: same items and same intervals, each `value` in kW. `null` if the energy is `null`. A `value` is `null` if the energy of that item is not a number. |
| `measurement_unit` | The one of the environment (a unit of power, e.g., `kW`). The values are converted to it. |
| `aggregation_method` | `average` when the energy is a `sum` (the average power over the interval). Otherwise, the same as the energy. |
| `generated` | The one of the energy. With several energies: `true` if any is `true`, or if one is missing or has no values. |

| Type of the energy | Type of the power |
|---|---|
| `energy_in_total`, `energy_out_total` | `power_in_total`, `power_out_total` |
| `energy_in_l1`, `energy_in_l2`, `energy_in_l3` | `power_in_l1`, `power_in_l2`, `power_in_l3` |
| `energy_out_l1`, `energy_out_l2`, `energy_out_l3` | `power_out_l1`, `power_out_l2`, `power_out_l3` |
| `energy_consumption_prediction` | `power_consumption_prediction` |
| `solar_energy_prediction` | `solar_power_prediction` |

The power is not a measurement of the entity: use `derived_from` to tell it apart from a power that was measured (e.g.,
the `power_in_total` of an EV charger). The data in `derived_data` and the totals of the `community` are not in the
environment, so the power of the totals of the `community` is added with the key of the datum (or its type) in the same way.

### `derived_data`

Data calculated from the `final_values` of the parameters of power (kW), which is what every Telemetry System can give.
A power that comes from energy (see above) is built before, so a Telemetry System that measures energy gives the same
result. There is no twin: the derived data are already in kW.

```json
"derived_data": {
  "solar_generation": {
    "values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
               "value": 12.5}],
    "measurement_unit": "kW",
    "aggregation_method": "average",
    "generated": false
  },
  "non_shiftable_load": {...}
}
```

| Name | Formula |
|---|---|
| `solar_generation` | Sum of the power of all the PV panels (their `power_out_total`). |
| `non_shiftable_load` | `grid_in + solar_generation - grid_out + battery_discharge - battery_charge` (never below 0). The grid in and out are the `power_in_total` and `power_out_total` of the grid meters, and the battery charge and discharge are the `power_in_total` and `power_out_total` of the batteries. A power that the installation does not have is not in the calculation. |

Each one has:

| Field | Meaning                                                                                                                                       |
|---|-----------------------------------------------------------------------------------------------------------------------------------------------|
| `values` | A list with the result for the period                                                                                                         |
| `measurement_unit` | Measurement unit of the values (`kW`).                                                                                                        |
| `aggregation_method` | How the values were combined (`average`).                                                                                                    |
| `generated` | `true` if the result is not real, e.g., one of the data needed did not arrive, is malformed or is in a measurement unit that is not suitable. |

If any of the problems above (or any other) happens to a datum, the calculation is made without it and `generated` is
`true`. If there is no value at all for the calculation of a derived datum, its `values` is `null` (and `generated` is
`true`). `null` means "no data", and it is not the same as `0.0`, which is a real value.

More derived data may be added in the future.

### `community`

Only present when the installation is part of a REC. It has the data of the community as a whole. Each total has a twin
with the same energy as power: `power_in_total` and `power_out_total`.

```json
"community": {
  "energy_in_total": {
    "values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
               "value": 0.01022000000025}],
    "generated": false,
    "measurement_unit": "kWh"
  },
  "energy_out_total": {...},
  "power_in_total": {
    "values": [{"period_start": "2026-11-09 16:19:15 +0000", "period_end": "2026-11-09 16:19:30 +0000",
               "value": 2.45280000006}],
    "generated": false,
    "measurement_unit": "kW"
  },
  "power_out_total": {...}
}
```

| Name | Meaning |
|---|---|
| `energy_in_total` | Energy taken from the grid by the installations of the community that shared their data for the same period, plus the installation itself. Only the grid meters count. |
| `energy_out_total` | Energy given to the grid by the same installations. |
| `power_in_total`, `power_out_total` | The same, as power (the energy divided by the hours of the period). |

Each one has:

| Field | Meaning |
|---|---|
| `values` | A list with the result for the period. |
| `measurement_unit` | Measurement unit of the values (`kWh`, and `kW` in the power). |
| `generated` | `true` if the result is not real, e.g., one of the data needed did not arrive, is malformed or is in a measurement unit that is not suitable. |

If any of the problems above (or any other) happens to a datum, the calculation is made without it and `generated` is
`true`. If there is no value at all for the calculation of a total, its `values` is `null` (and `generated` is `true`),
and so is the one of its twin. `null` means "no data", and it is not the same as `0.0`, which is a real value.

More fields may be added to `community` in the future.
