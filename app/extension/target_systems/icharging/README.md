# i-charging Target System

Sends power limits to the i-charging chargers.

- `ic_target_launcher.py` – validates the `icharging` block of the instance configuration (`AsyncRabbitMQ`, a `connection` and `topology.actuation.exchanges[0]` with `exchange_name` and `routing_key`) and builds the adapter and the Output Handler.
- `ic_target_adapter.py` – turns each actuator decision into one request:

```json
{"type": "setlimit", "value": {"serialnumber": "AC000001", "plug": 1, "power": 7.4}}
```

## Rules

- Only `ev_charger` entities; `destination_measurement_unit` must be `kW` (the value is converted from the actuator unit).
- `destination` in the environment is `"<serialnumber>_<plug>"` (same as the `match_key` of the telemetry).
- The power is rounded to 1 decimal. Negative power is ignored with a warning.
- The request goes to the default exchange (`exchange_name: ""`) with routing key `RPC`, with `expiration` of 10 s.

## Limitations

- The API does not say that a `setlimit` is answered, so `ICActuationErrorHandlingLogic` does not look for errors in answers: only an exception of the Output Handler (e.g., the broker is unreachable) is an error, and it is retried 3 times, 1 second apart. If i-charging starts to answer, its `find_error` is where the answers are analysed.
- The `setlimit` format comes from the old forwarder (`ic_forwarder.py`); it is not in the i-charging API document and must be confirmed (including plug numbering, 0 or 1).

## Testing

Run `icharging_probe/simulator.py` (it prints the `setlimit` it receives) and then
`python icharging_probe/actuation_probe.py EVC01 5.5`.
