"""Interactive two-sample diagnostic. No configuration files, scheduler or output systems."""
import asyncio
import getpass
import logging
import sys
import warnings

from .shelly_cloud_endpoint_builder import ShellyCloudEndpointBuilder
from .shelly_cloud_input_handler import RequestGate, ShellyCloudInputHandler
from .shelly_cloud_telemetry_adapter import ShellyCloudTelemetryAdapter


async def probe(server, ids, key):
    batches = ShellyCloudEndpointBuilder.status_batches(ids)
    if len(batches) != 1 or not key:
        raise ValueError("Provide 1 to 10 devices and a non-empty key")
    logger = logging.getLogger(__name__)
    entities, mapping = {}, {}
    for index, device in enumerate(batches[0]["ids"], 1):
        params = {}
        entities[f"Meter {index}"] = {"entity_type_id": "grid_meter", "parameters": params}
        for channel in range(3):
            for flow, field in (("in", "total"), ("out", "total_returned")):
                name = f"emeters.{channel}.{field}"
                tag = f"{index}.{name}"
                params[tag] = {"parameter_type_id": f"energy_{flow}_l{channel + 1}", "measurement_unit": "Wh"}
                mapping[tag] = {"fetch_key": device, "match_key": name, "source_measurement_unit": "Wh",
                                "shelly_accumulation": "lifetime"}
    adapter = ShellyCloudTelemetryAdapter("probe", {"entities": entities}, mapping, logger, "UTC", 60)
    received = set()
    clocks = {}

    async def collect(snapshot):
        for index, device in enumerate(batches[0]["ids"], 1):
            status = snapshot["devices"].get(device)
            if not status:
                continue
            clock = adapter.status_clock(status)
            if type(clock) not in (int, float) or not 0 < clock < 1e11:
                print(f"Meter {index}: no usable Cloud timestamp")
                continue
            age = int(snapshot["slot"].timestamp() - clock)
            previous = clocks.get(device)
            if previous is not None and clock == previous:
                print(f"Meter {index}: same Cloud snapshot, no new interval")
            elif previous is not None and clock > previous:
                print(f"Meter {index}: Cloud updates {clock - previous:g} s apart")
            print(f"Meter {index}: Cloud timestamp {age:+d} s before polling slot")
            clocks[device] = clock
        for meter, message in adapter.adapt(snapshot).items():
            for tag, reading in message["parameters"].items():
                print(f"{meter}, {mapping[tag]['match_key']}: {reading['values'][0]['value']:.6g} Wh")
                received.add(meter)

    handler = ShellyCloudInputHandler(
        host=server, key=key, batches=batches, gate=RequestGate(),
        frequency=60, offset=0, callback=collect, logger=logger,
    )
    await handler.connect()
    try:
        loop = asyncio.get_running_loop()
        second_poll = loop.time() + 60
        await handler.poll()
        print("Waiting for the second sample...", flush=True)
        await asyncio.sleep(max(0, second_poll - loop.time()))
        await handler.poll()
        for missing in entities.keys() - received:
            print(f"{missing}: no pair of valid Gen1 readings")
        return received == entities.keys()
    finally:
        await handler.stop()


def main():
    if not sys.stdin.isatty():
        raise SystemExit("Use an interactive terminal.")
    server = input("Shelly Server URI (https://...): ").strip()
    ids = input("Device IDs, separated by spaces: ").split()
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("error", getpass.GetPassWarning)
            key = getpass.getpass("Full authorization key, including any prefix (hidden): ").strip()
        if not asyncio.run(probe(server, ids, key)):
            raise SystemExit("Incomplete Cloud response.")
    except (ValueError, getpass.GetPassWarning, EOFError, KeyboardInterrupt):
        raise SystemExit("Check the terminal, server URI, device IDs and key.") from None


if __name__ == "__main__":
    main()
