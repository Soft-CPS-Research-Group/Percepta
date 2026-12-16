"""Resample one Gen1 meter at UTC minute boundaries using source timestamps."""
from datetime import datetime

from app.core.utils.time_utils import format_timestamp
from app.extension.utils.labels import PARAMETER_TYPE_EXPECTED_TYPES
from .shelly_cloud_telemetry_adapter import ShellyCloudTelemetryAdapter


class MinuteAdapter(ShellyCloudTelemetryAdapter):
    # Bound work for an invalid clock or an extended outage. Never charge the
    # whole gap to the first new minute.
    MAX_GAP = 24 * 3600

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        devices = {rule[1] for rule in self._channels.values()}
        if len(devices) != 1 or self._frequency != 60:
            raise ValueError("Interval recovery requires one meter per environment at 60 s")
        self.device = devices.pop()
        self._partial = {}

    def _minutes(self, key, clock, counter):
        previous = self._previous.get(key)
        self._previous[key] = (clock, counter)
        if previous is None:
            return []
        start, base = previous
        if counter < base or clock - start > self.MAX_GAP:
            self._partial.pop(key, None)
            self._logger.warning(f"Shelly Cloud: reset baseline for {key} after counter reset or long gap")
            return []

        # Difference of interpolated counter readings. Carry the last partial
        # minute across polls. Never invent the time before the initial sample.
        amount, seconds = self._partial.pop(key, (0.0, 0))
        values = []
        cursor = start
        while cursor < clock:
            end = min(clock, (cursor // 60 + 1) * 60)
            amount += (counter - base) * (end - cursor) / (clock - start)
            seconds += end - cursor
            if end % 60 == 0:
                if seconds == 60:
                    values.append({
                        "timestamp": format_timestamp(datetime.fromtimestamp(end, self._tz)),
                        "value": amount,
                        "generated": not (start == end - 60 and clock == end),
                    })
                amount, seconds = 0.0, 0
            cursor = end
        if seconds:
            self._partial[key] = amount, seconds
        return values

    def adapt(self, message):
        status = message["devices"].get(self.device)
        if not isinstance(status, dict):
            return {}
        clock = self.status_clock(status)
        slot = int(message["slot"].timestamp())
        if (type(clock) not in (int, float) or not slot - self.MAX_GAP <= clock < slot + 60
                or int(clock) != clock):
            return {}
        clock = int(clock)
        params = {}
        with self._lock:
            if self._last_slot is not None and clock <= self._last_slot:
                return {}
            self._last_slot = clock
            for key, (entity, _, channel, field) in self._channels.items():
                counter = self._counter(status, channel, field)
                if counter is None:
                    self._previous.pop(key, None)
                    self._partial.pop(key, None)
                    continue
                rows = self._minutes(key, clock, counter)
                if rows:
                    params.setdefault(entity, {})[key] = {
                        "parameter_type_id": self._entities[entity]["parameters"][key]["parameter_type_id"],
                        "values": rows,
                    }
        result = {}
        for entity, readings in params.items():
            spec = self._entities[entity]
            valid = self.parameters_validation(self.convert_to_schema_units(readings),
                                               spec["parameters"], PARAMETER_TYPE_EXPECTED_TYPES, entity)
            if valid:
                result.update(self._message_creator(valid, entity, spec["entity_type_id"],
                                                    format_timestamp(message["slot"].astimezone(self._tz))))
        return result
