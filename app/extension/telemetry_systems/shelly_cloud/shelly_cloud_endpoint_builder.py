"""The Shelly Cloud v2 status API accepts up to ten device IDs per request."""
import re

from app.core.endpoint_builders.endpoint_builder_base import EndpointBuilderBase


class ShellyCloudEndpointBuilder(EndpointBuilderBase):
    PATH = "/v2/devices/api/get"
    BATCH_SIZE = 10

    async def build_endpoints(self):
        return self.status_batches(rule.get("fetch_key") for rule in self._source_mapping_rules.values())

    @classmethod
    def status_batches(cls, keys):
        ids = {}
        for key in keys:
            if not isinstance(key, str) or not re.fullmatch(r"[a-fA-F0-9]{6,16}", key):
                raise ValueError("Shelly Cloud requires a hexadecimal device ID in fetch_key")
            ids[key.lower()] = None
        if not ids:
            raise ValueError("Shelly Cloud requires at least one device")
        devices = list(ids)
        return [
            {"ids": devices[i:i + cls.BATCH_SIZE], "select": ["status"],
             "pick": {"status": ["emeters", "_updated", "unixtime"]}}
            for i in range(0, len(devices), cls.BATCH_SIZE)
        ]
