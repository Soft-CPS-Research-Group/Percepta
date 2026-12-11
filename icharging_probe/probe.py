"""Simple i-charging test: reads the configuration and the environment, sends the runtime request and prints
everything that arrives, until Ctrl+C.

Run it from the root of the repository:
    python icharging_probe/probe.py            # listens until Ctrl+C
    python icharging_probe/probe.py 60         # listens for 60 seconds
    python icharging_probe/probe.py --config=probe_configuration_local.json   # local RabbitMQ
    python icharging_probe/probe.py installations   # asks which installations exist (real names) and stops

The password is the one in probe_configuration.json.
"""
import asyncio
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.core.input_handlers.input_handlers_launcher import InputHandlersLauncher  # noqa: E402
from app.core.output_handlers.output_handlers_launcher import OutputHandlersLauncher  # noqa: E402
from app.core.utils.environment_placeholder import replace_environment_in  # noqa: E402

CONFIGURATION = ROOT / "icharging_probe" / "probe_configuration.json"
for _argument in sys.argv[1:]:                  # --config=probe_configuration_local.json uses another file
    if _argument.startswith("--config="):
        CONFIGURATION = ROOT / "icharging_probe" / _argument.split("=", 1)[1]
ENVIRONMENTS = ROOT / "environment_files" / "environments_icharging.json"


def as_text(payload) -> str:
    """The message, pretty-printed if it is JSON."""
    text = payload.decode("utf-8", "replace") if isinstance(payload, (bytes, bytearray)) else str(payload)
    try:
        return json.dumps(json.loads(text), indent=2, ensure_ascii=False)
    except ValueError:
        return text


async def main(seconds, list_installations=False) -> None:
    logger = logging.getLogger("icharging_probe")

    # 1. The configuration and the environment
    configuration = json.load(open(CONFIGURATION, encoding="utf-8"))
    info = configuration["external_systems"]["telemetry_systems"]["icharging"]["connection_configuration"]["connection_info"]
    environment_name = next(iter(json.load(open(ENVIRONMENTS, encoding="utf-8"))))
    frequency = configuration["frequency"]["value"]

    connection = info["connection"]
    topology = replace_environment_in(info["topology"], environment_name)
    request = {"type": "runtime", "value": {"installations": [environment_name], "frequency": frequency}}
    if list_installations:
        request = {"type": "installations"}

    # 2. What to do with each message that arrives
    async def on_message(envelope: dict) -> bool:
        print(f"\n--- {datetime.now():%H:%M:%S} ---")
        print(as_text(envelope["payload"]))
        return True

    input_handler = output_handler = rpc_listener = None
    try:
        # 3. Listen to the exchange of the installation
        if not list_installations:
          input_handler = await InputHandlersLauncher(logger).build_input_handler(
            "AsyncRabbitMQ", topology["ingestion"], on_message, connection, logger)
          await input_handler.start()
          print(f"Listening to the exchange {environment_name!r}")

        # 4. Send the runtime request and show the response
        output_handler, rpc_listener = await OutputHandlersLauncher(logger).build_output_handler(
            "AsyncRabbitMQ", topology["runtime_request"], connection, logger)
        await rpc_listener.start()
        block = topology["runtime_request"]["exchanges"][0]
        reply_queue = block["rpc_properties"]["reply_to"]["exchanges"][0]["queues"][0]["routing_key"]
        print("Sending the request:")
        print(f"  exchange    : {block['exchange_name']!r} (default exchange)" if block["exchange_name"] == "" else f"  exchange    : {block['exchange_name']!r}")
        print(f"  routing_key : {block['routing_key']!r}")
        print(f"  properties  : {block.get('message_properties', {})}, reply_to={reply_queue!r}, + message_id and correlation_id (generated)")
        print(f"  body        : {json.dumps(request)}")
        for response in (await output_handler.send(request) or {}).values():
            if response.get("status") == 408:
                print("Response: none (timeout)")
            else:
                print(f"Response: {as_text(response.get('payload'))}")

        if list_installations:
            return

        # 5. Keep listening
        print("Waiting for data (Ctrl+C to stop) ...")
        await asyncio.sleep(seconds) if seconds else await asyncio.Event().wait()
    except Exception as error:  # noqa: BLE001
        print(f"\nERROR {type(error).__name__}: {error}")
    finally:
        for handler in (input_handler, rpc_listener, output_handler):
            if handler is not None:
                try:
                    await handler.stop()
                except Exception:  # noqa: BLE001
                    pass


if __name__ == "__main__":
    try:
        positional = [a for a in sys.argv[1:] if not a.startswith("--")]
        arg = positional[0] if positional else None
        if arg == "installations":
            asyncio.run(main(None, list_installations=True))
        else:
            asyncio.run(main(int(arg) if arg else None))
    except KeyboardInterrupt:
        print("\nStopped.")
