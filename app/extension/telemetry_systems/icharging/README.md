# i-charging Telemetry System

Charging sessions of an i-charging installation, over RabbitMQ.

- `ic_telemetry_launcher.py`: validates the configuration, builds the Adapter and the RabbitMQ Input Handler, and (if
  `topology.runtime_request` exists) sends the `runtime` request, which makes i-charging start sending data, at the frequency of the
  instance. A failure of that
  request is only a warning.
- `ic_endpoint_builder.py`: replaces `{environment}` in the topology. The exchange is the environment name **as it is**
  (with spaces), because i-charging names its fanout exchange after the installation.
- `ic_telemetry_adapter.py`: translates the observation of an installation. By entity type and parameter type:
  `ev_charger` `power_in_total` (kW, `charging.session[].power`) and `electric_vehicle` (`user.id` of the session), both with the
  `match_key` `"<serialnumber>_<plug>"`; `pv_panel` `power_out_total` (`pv.production`, kW; divided equally if the environment has more than one); `battery` `state_of_charge`
  (`battery.soc`, %); `grid_meter` `power_in_l1`/`l2`/`l3`/`total` (`meter.values`, kW, `match_key` is the meter id).
  The flexibility and the `soc` of the sessions are not translated.
  Only what is in the message is sent, except the power of the chargers: a charger that is not in the message is given its
  last power and its last vehicle (always from the same message) while they are valid (`temporal_behavior.max_reading_age_seconds` of its parameter: the message must be at most
  that after the one the power came in), and `ABSENT_CHARGER_POWER_KW` (0, without a vehicle) after that. The same happens when the power of a session is not a number
  (it is logged). These values are sent with `"generated": true`, or if it never had one, or if the
  parameter has no `max_reading_age_seconds`. An `{"error": ...}` message is logged.

The configuration is the `icharging` block of `percepta_instance_configuration.json`. To test without the real
i-charging, see `icharging_probe/` (`simulator.py` and `probe.py`).
