"""Simple i-charging actuation test: sends ONE "setlimit" request through the Target System of i-charging (the same
launcher, adapter and Output Handler that Percepta uses), and prints what was sent.

Run it from the root of the repository, with the simulator running on the same broker:
    python icharging_probe/actuation_probe.py                    # EVC01 limited to 5.5 kW
    python icharging_probe/actuation_probe.py EVC02 7.4          # the actuator of EVC02 limited to 7.4 kW
    python icharging_probe/actuation_probe.py EVC01 5.5 --config=configs/percepta_instance_configuration.json

It reads the 'icharging' Target System of the instance configuration (by default configs/percepta_instance_configuration.json)
and the first environment of environment_files/environments_icharging.json. The simulator prints each "setlimit" it gets.
"""
import asyncio
import json
import logging
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.core.output_handlers.output_handlers_launcher import OutputHandlersLauncher  # noqa: E402
from app.extension.target_systems.icharging.ic_target_launcher import ICTargetLauncher  # noqa: E402

CONFIGURATION = ROOT / "configs" / "percepta_instance_configuration.json"
for _argument in sys.argv[1:]:
    if _argument.startswith("--config="):
        CONFIGURATION = ROOT / _argument.split("=", 1)[1]
ENVIRONMENTS = ROOT / "environment_files" / "environments_icharging.json"


async def main(entity_id: str, power: float) -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s | %(name)s | %(message)s")
    logger = logging.getLogger("icharging_actuation_probe")

    configuration = json.load(open(CONFIGURATION, encoding="utf-8"))["external_systems"]["target_systems"]["icharging"]
    environments = json.load(open(ENVIRONMENTS, encoding="utf-8"))
    environment_name = next(iter(environments))
    environment = environments[environment_name]

    # The actuator of the entity, with what the 'actuator_mapping' of the environment says about it
    actuators = environment["entities"][entity_id]["actuators"]
    actuator_id = next(iter(actuators))
    mapping = environment["target_systems"]["icharging"]["actuator_mapping"][actuator_id]
    decision = {
        "id": entity_id, "entity_type_id": environment["entities"][entity_id]["entity_type_id"],
        "actuators": {actuator_id: {"actuator_type_id": actuators[actuator_id]["actuator_type_id"], "value": power, **mapping}},
        "timestamp": "now"
    }

    components = await ICTargetLauncher(OutputHandlersLauncher(logger), logger).launch(
        "icharging", configuration, environment_name, environment, logger)
    try:
        for mapped in components.adapter.adapt_decisions([decision]):
            print(f"Sending: {json.dumps(mapped.message)}")
            response = await components.output_handler.send(mapped.message, **mapped.send_arguments)
            print(f"Response of the Output Handler: {response!r}")
        await asyncio.sleep(1)      # lets the message leave before the connection is closed
    finally:
        await components.output_handler.stop()


if __name__ == "__main__":
    positional = [a for a in sys.argv[1:] if not a.startswith("--")]
    try:
        asyncio.run(main(positional[0] if positional else "EVC01", float(positional[1]) if len(positional) > 1 else 5.5))
    except Exception as error:  # noqa: BLE001
        print(f"\nERROR {type(error).__name__}: {error}")
