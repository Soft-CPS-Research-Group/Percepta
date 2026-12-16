"""Convert Gen1 EM/3EM cumulative meters into interval energy."""
import re
from datetime import datetime, timezone
from threading import Lock

from app.core.data_ingestion.telemetry_adapter_base import TelemetryAdapterBase
from app.extension.utils.labels import Label, PARAMETER_TYPE_EXPECTED_TYPES


class ShellyCloudTelemetryAdapter(TelemetryAdapterBase):
    """State is local to one environment. The first reading establishes a baseline."""

    def __init__(self, environment, environment_specs, source_mapping_rules, logger,
                 timezone, frequency):
        super().__init__(environment, timezone, logger)
        self._entities = environment_specs["entities"]
        self._frequency = frequency
        self._lock = Lock()
        self._last_slot = None
        self._previous = {}
        self._channels = {}
        for entity_id, entity in self._entities.items():
            for key, spec in entity["parameters"].items():
                if key not in source_mapping_rules:
                    continue
                rule = source_mapping_rules[key]
                match = re.fullmatch(r"emeters\.([012])\.(total|total_returned)",
                                     rule.get("match_key") or "")
                if (entity["entity_type_id"] not in (Label.GRID_METER.value, Label.PV_PANEL.value,
                                                      Label.ELECTRIC_VEHICLE_CHARGER.value)
                        or not match or rule.get("shelly_accumulation") != "lifetime"
                        or rule.get("source_measurement_unit") != "Wh"
                        or spec.get("measurement_unit") not in ("Wh", "kWh")
                        or not re.fullmatch(r"energy_(in|out)_(total|l[123])", spec["parameter_type_id"])
                        or spec.get("derived_from")):
                    raise ValueError(f"Shelly Cloud: invalid cumulative energy mapping for {key}")
                self._channels[key] = (entity_id, rule["fetch_key"].lower(),
                                       int(match[1]), match[2])
        if self._channels.keys() != source_mapping_rules.keys():
            raise ValueError("Shelly Cloud: unmapped parameter")
        self._prepare_unit_conversion(self._entities, source_mapping_rules)

    @staticmethod
    def status_clock(status):
        # Gen1 unixtime may stay frozen for hours while the Cloud updates the
        # counters. A malformed Cloud timestamp must not bypass freshness checks.
        if "_updated" not in status:
            return status.get("unixtime")
        try:
            updated = datetime.strptime(status["_updated"], "%Y-%m-%d %H:%M:%S")
        except (ValueError, TypeError):
            return float("nan")
        return updated.replace(tzinfo=timezone.utc).timestamp()

    @staticmethod
    def _counter(status, channel, field):
        meters = status.get("emeters")
        if not isinstance(meters, list) or channel >= len(meters):
            return None
        meter = meters[channel]
        if not isinstance(meter, dict) or meter.get("is_valid", True) is not True:
            return None
        value = meter.get(field)
        if type(value) not in (float, int) or not 0 <= value < 1e20:
            return None
        return float(value)

    def adapt(self, message):
        # The handler gives us one snapshot per polling slot, including partial responses.
        slot = message["slot"]
        end = int(slot.timestamp())
        stamp = slot.astimezone(self._tz).strftime("%Y-%m-%d %H:%M:%S %z")
        parameters = {}
        with self._lock:
            if self._last_slot is not None and end <= self._last_slot:
                return {}
            contiguous = self._last_slot == end - self._frequency
            current = {}
            for key, (entity_id, device, channel, field) in self._channels.items():
                status = message["devices"].get(device)
                if not isinstance(status, dict):
                    continue
                clock = self.status_clock(status)
                if clock is not None and (type(clock) not in (float, int)
                                          or not end - self._frequency <= clock <= end + self._frequency):
                    continue
                value = self._counter(status, channel, field)
                if value is None:
                    continue
                previous = self._previous.get(key)
                if previous and clock is not None and previous[1] is not None and clock <= previous[1]:
                    continue
                current[key] = (value, clock)
                # A reset, missing channel or skipped poll must never become a one-slot spike.
                if not contiguous or previous is None or value < previous[0]:
                    continue
                spec = self._entities[entity_id]["parameters"][key]
                parameters.setdefault(entity_id, {})[key] = {
                    "parameter_type_id": spec["parameter_type_id"],
                    "values": [{"timestamp": stamp, "value": value - previous[0]}],
                }
            self._previous = current
            self._last_slot = end

        messages = {}
        for entity_id, readings in parameters.items():
            spec = self._entities[entity_id]
            valid = self.parameters_validation(
                self.convert_to_schema_units(readings), spec["parameters"],
                PARAMETER_TYPE_EXPECTED_TYPES, entity_id
            )
            if valid:
                messages.update(self._message_creator(valid, entity_id, spec["entity_type_id"], stamp))
        return messages
