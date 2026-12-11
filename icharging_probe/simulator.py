"""Fake i-charging: waits for the "runtime" request of Percepta and then publishes ALWAYS THE SAME message (below) to the
fanout exchange of the installation, with the frequency that the request asks for. Only "time" is set to the current
time when it is sent.

    python icharging_probe/simulator.py --config=probe_configuration_local.json     # on the local RabbitMQ
    python icharging_probe/simulator.py                                             # on the broker of probe_configuration.json

It only does two things: it receives the "runtime" request and it sends the data with the frequency of that request.
It declares the exchange and the queue 'RPC' on the broker it connects to, so use it on your own (local) broker.

- It sends NO data until the first "runtime" request arrives on the queue 'RPC':
  {"type": "runtime", "value": {"installations": ["i-charging headquarters 3Phase"], "frequency": 15}}
- Every new "runtime" request changes the frequency (in seconds) at once: the next message is sent right away, and the
  following ones with the new frequency.
- The request is answered to its 'reply_to' queue (see RUNTIME_RESPONSE). It is refused without a 'message_id' in the AMQP
  properties, and answered with an error (code 02 or 03, as in the API document) if it is incorrect or does not have this
  installation.
- A "setlimit" request (the actuation of Percepta) is only printed, to check what Percepta sends. It is not answered, and
  nothing is done with it.
- Other types of request are not answered.

Stop with Ctrl+C.
"""
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import aio_pika

CONFIGURATION = Path(__file__).resolve().parent / "probe_configuration.json"
for argument in sys.argv[1:]:
    if argument.startswith("--config="):
        CONFIGURATION = CONFIGURATION.parent / argument.split("=", 1)[1]

EXCHANGE = "i-charging headquarters 3Phase"

# ---- THE MESSAGE (chargers without a session are NOT sent, as the real i-charging does) ----
MESSAGE = """
{
  "installation": "i-charging headquarters 3Phase",
  "observation": {
    "time": "2026-12-10T20:00:00Z",
    "battery.soc": 50.0,
    "pv.production": 12.5,
    "charging.session": [
    {"id": "session 101", "serialnumber": "AC000001", "user.id": "user1", "card.id": "card1", "plug": 1, "soc": 45, "power": 7.4,
     "flexibility": {"arrival.time": "18:00:00", "departure.time": "23:00:00", "vehicle.model": "Simulated EV",
                     "energy.min": 10.0, "energy.total": 40.0, "prioritary": false, "optimization": true, "departure.soc": 80}},
    {"id": "session 102", "serialnumber": "AC000002", "user.id": "user2", "card.id": "card2", "plug": 1, "soc": 62, "power": 11.0,
     "flexibility": {"arrival.time": "18:00:00", "departure.time": "23:00:00", "vehicle.model": "Simulated EV",
                     "energy.min": 10.0, "energy.total": 40.0, "prioritary": false, "optimization": true, "departure.soc": 80}},
    {"id": "session 103", "serialnumber": "AC000003", "user.id": "user3", "card.id": "card3", "plug": 1, "soc": 30, "power": 3.7,
     "flexibility": {"arrival.time": "18:00:00", "departure.time": "23:00:00", "vehicle.model": "Simulated EV",
                     "energy.min": 10.0, "energy.total": 40.0, "prioritary": false, "optimization": true, "departure.soc": 80}},
    {"id": "session 104", "serialnumber": "ACEXT001", "user.id": "user4", "card.id": "card4", "plug": 1, "soc": 80, "power": 7.4,
     "flexibility": {"arrival.time": "18:00:00", "departure.time": "23:00:00", "vehicle.model": "Simulated EV",
                     "energy.min": 10.0, "energy.total": 40.0, "prioritary": false, "optimization": true, "departure.soc": 80}}
    ],
    "meter.values": [
      {"id": "PT", "l1": 14.0, "l2": 14.0, "l3": 14.0, "l123": 42.0}
    ]
  }
}
"""

# ---- THE RESPONSE to the "runtime" request ----
# ASSUMPTION: the API document does not describe any response to "runtime" (it only changes the frequency)
RUNTIME_RESPONSE = {"status": "ok"}


def check_setlimit(body):
    """Says what the "setlimit" request asks for, or what is wrong with it."""
    value = body.get("value")
    if not isinstance(value, dict) or not isinstance(value.get("serialnumber"), str) \
            or isinstance(value.get("plug"), bool) or not isinstance(value.get("plug"), int) \
            or isinstance(value.get("power"), bool) or not isinstance(value.get("power"), (int, float)):
        return f"INCORRECT, it needs 'serialnumber' (text), 'plug' (number) and 'power' (number): {value!r}"
    return f"charger {value['serialnumber']}_{value['plug']} limited to {value['power']} kW"


class Frequency:
    """The frequency that was asked for (None until the first "runtime" request) and an event that says it changed."""

    def __init__(self):
        self.seconds = None
        self.changed = asyncio.Event()

    def set(self, seconds):
        self.seconds = seconds
        self.changed.set()


def check_runtime(body):
    """None if the request is correct, or the error of the API document that i-charging would answer."""
    value = body.get("value")
    frequency = value.get("frequency") if isinstance(value, dict) else None
    installations = value.get("installations") if isinstance(value, dict) else None
    if isinstance(frequency, bool) or not isinstance(frequency, (int, float)) or frequency <= 0 \
            or not isinstance(installations, list) or not installations:
        return {"error": 2, "description": "Incomplete/incorrect request."}
    missing = [installation for installation in installations if installation != EXCHANGE]
    if missing:
        return {"error": 3, "description": f"installation '{missing[0]}' does not exist."}
    return None


async def answer_requests(channel, frequency):
    """Answers the "runtime" requests of the queue 'RPC' (to their reply_to queue) and sets the frequency."""
    queue = await channel.declare_queue("RPC", durable=True)
    async with queue.iterator() as requests:
        async for request in requests:
            async with request.process():
                body = json.loads(request.body)
                print(f"{datetime.now():%H:%M:%S} request on RPC: {json.dumps(body)} (message_id={request.message_id})")
                if not request.message_id:      # the i-charging requires it in the properties of the message
                    print("  -> REFUSED: the request has no message_id (it is required in the AMQP properties)")
                    continue
                if body.get("type") == "setlimit":
                    print(f"  -> setlimit received: {check_setlimit(body)}")
                    continue
                if body.get("type") != "runtime":
                    print("  -> not answered (this simulator only answers 'runtime')")
                    continue

                response = check_runtime(body)
                if response is None:
                    response = RUNTIME_RESPONSE
                    frequency.set(body["value"]["frequency"])
                    print(f"  -> frequency is now {frequency.seconds} s")
                else:
                    print(f"  -> error: {response}")

                if request.reply_to:
                    await channel.default_exchange.publish(
                        aio_pika.Message(body=json.dumps(response).encode(), correlation_id=request.correlation_id,
                                         content_type="application/json"),
                        routing_key=request.reply_to)
                    print("  -> answered")


async def publish_data(exchange, frequency):
    """Publishes the message with the frequency that was asked for, once there is one. A new frequency is used at once."""
    print("Waiting for the 'runtime' request (no data is sent before it)...")
    await frequency.changed.wait()
    while True:
        frequency.changed.clear()
        message = json.loads(MESSAGE)
        now = datetime.now(timezone.utc)
        message["observation"]["time"] = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
        await exchange.publish(aio_pika.Message(body=json.dumps(message).encode(), content_type="application/json"), routing_key="")
        print(f"{datetime.now():%H:%M:%S} published (next in {frequency.seconds} s)")
        try:
            await asyncio.wait_for(frequency.changed.wait(), timeout=frequency.seconds)
        except asyncio.TimeoutError:
            pass


async def main():
    connection_info = json.load(open(CONFIGURATION, encoding="utf-8"))["external_systems"]["telemetry_systems"]["icharging"][
        "connection_configuration"]["connection_info"]["connection"]

    connection = await aio_pika.connect(
        host=connection_info["host"], port=connection_info["port"], virtualhost=connection_info.get("vhost", "/"),
        login=connection_info["auth"]["username"], password=connection_info["auth"]["password"])

    async with connection:
        channel = await connection.channel()

        exchange = await channel.declare_exchange(EXCHANGE, aio_pika.ExchangeType.FANOUT, durable=True)

        frequency = Frequency()
        await asyncio.gather(answer_requests(channel, frequency), publish_data(exchange, frequency))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
    except Exception as error:
        print(f"\nERROR {type(error).__name__}: {error}")
