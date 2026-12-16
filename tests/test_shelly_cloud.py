"""Offline contract tests. No access to Shelly, brokers or physical devices."""
import asyncio
import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import aiohttp
import pytest

from app.core.data_ingestion.data_ingestion_launcher import DataIngestionLauncher
from app.core.data_processing.data_issue_handling.derived_sum_approach import DerivedSumApproach
from app.core.data_processing.data_issue_handling.frequency_harmonisation_approach import FrequencyHarmonisationApproach
from app.extension.telemetry_systems.shelly_cloud.probe import probe
from app.core.data_processing.data_issue_handling.data_issue_handling_approaches_launcher import (
    DataIssueHandlingApproachesLauncher,
)
from app.core.data_processing.data_processing_service import DataProcessingService
from app.core.output_handlers.log_output_handler import LogOutputHandler
from app.core.utils.class_loader import load_class
from app.core.utils.environments_configuration import EnvironmentsConfiguration
from app.core.utils.instance_configuration import InstanceConfiguration
from app.extension.telemetry_systems.shelly_cloud import shelly_cloud_input_handler as cloud
from app.extension.telemetry_systems.shelly_cloud.shelly_cloud_telemetry_adapter import (
    ShellyCloudTelemetryAdapter,
)
from app.extension.telemetry_systems.shelly_cloud.shelly_cloud_telemetry_launcher import (
    ShellyCloudTelemetryLauncher,
)
from app.extension.utils.quantities import power_twin

ROOT = Path(__file__).resolve().parents[1]
START = 1800000000


def example(name="example-em"):
    return json.loads((ROOT / "environment_files/environments_shelly_cloud.json").read_text())[name]


def mapping(env):
    return env["telemetry_systems"]["shelly_cloud"]["source_mapping"]


def adapter(env):
    return ShellyCloudTelemetryAdapter("example", env, mapping(env), Mock(), "UTC", 60)


def sample(minute, total, **extra):
    return {"slot": datetime.fromtimestamp(START + minute * 60, timezone.utc),
            "devices": {"aabbcc": {"emeters": [{"total": total}], **extra}}}


def energy(message, key="grid_energy_in_total"):
    return message["grid"]["parameters"][key]["values"][0]["value"]


def response(payload):
    reply = MagicMock(status=200)
    reply.json = AsyncMock(return_value=payload)
    return reply


def test_native_ingestion(monkeypatch):
    key = "test-prefix-" + "0" * 80
    monkeypatch.setenv("SHELLY_CLOUD_AUTH_KEY", key)
    config = InstanceConfiguration(str(ROOT / "examples/shelly_cloud/percepta_instance_configuration.json"))
    environments = {name: example(name) for name in ("example-em", "example-3em")}
    EnvironmentsConfiguration(environments, config.telemetry_systems, (), ())

    async def run():
        launcher = DataIngestionLauncher(config, Mock(), Mock(), Mock())
        with (patch.object(cloud.AsyncPeriodicScheduler, "start"),
              patch.object(cloud.AsyncHTTPConnector, "request") as post,
              patch.object(LogOutputHandler, "send") as send,
              patch.object(cloud, "time", wraps=cloud.time) as clock):
            try:
                em, = await launcher.launch_environment("example-em", environments["example-em"])
                three, = await launcher.launch_environment("example-3em", environments["example-3em"])
                assert em._gate is three._gate
                for i in range(2):
                    clock.time.return_value = START + 60 * i
                    post.return_value = response([
                        {"id": "AABBCC", "online": 1, "status": {"emeters": [
                            {"total": 12345 + 10*i, "total_returned": 45 + 2*i}]}},
                        {"id": "ddeeff", "online": 0, "status": {"emeters": [{"total": 30*i}]}},
                        {"id": "ffffff", "online": 1, "status": {}}, None])
                    await em.poll()
                    if not i:
                        send.assert_not_awaited()
                assert post.await_count == 2
                post.assert_awaited_with("POST", "/v2/devices/api/get",
                    json={"ids": ["aabbcc", "ddeeff"], "select": ["status"],
                          "pick": {"status": ["emeters", "_updated", "unixtime"]}},
                    params={"auth_key": key}, allow_redirects=False, timeout=5)
                send.assert_awaited_once()
                message = send.await_args.args[0]
                assert set(message) == {"grid"}
                assert energy(message) == pytest.approx(0.010)
                assert energy(message, "grid_energy_out_total") == pytest.approx(0.002)
            finally:
                await launcher.stop()
    asyncio.run(run())


def test_three_phase_power_from_energy():
    env = example("example-3em")
    convert = adapter(env)
    for i in range(2):
        data = sample(i, 0)
        data["devices"] = {"aabbccddee01": {"emeters": [
            {"total": 100 + i * increment} for increment in (10, 20, 30)]}}
        result = convert.adapt(data)
    for approach in (FrequencyHarmonisationApproach, DerivedSumApproach):
        result = approach(env, 60, Mock()).handle(result, data["slot"])
    assert energy(result) == pytest.approx(0.06)
    schema = env["entities"]["grid"]["parameters"]["grid_power_in_total"]
    sources = [{"final_values": [{"period_start": "2026-12-01 11:00:00 +0000",
                                  "period_end": "2026-12-01 11:01:00 +0000",
                                  "value": energy(result, key)}],
                "measurement_unit": "kWh", "aggregation_method": "sum", "generated": False}
               for key in schema["derived_from"]]
    twin = power_twin(sources, schema)
    assert twin["final_values"][0]["value"] == pytest.approx(3.6)
    assert twin["measurement_unit"] == "kW"
    assert twin["generated"] is False


@pytest.mark.parametrize("bad", [True, -1, None, "1", float("nan"), float("inf")])
def test_bad_counter_drops_baseline(bad):
    adapt = adapter(example()).adapt
    assert not adapt(sample(0, 100))
    assert not adapt(sample(1, bad))
    assert not adapt(sample(2, 200))
    assert energy(adapt(sample(3, 200))) == 0


def test_reset_gaps_and_duplicate_slots():
    adapt = adapter(example()).adapt
    assert not adapt(sample(0, 500))
    assert not adapt(sample(1, 0))
    assert not adapt(sample(1, 999))
    assert not adapt(sample(0, 888))
    assert energy(adapt(sample(2, 10))) == pytest.approx(0.01)
    assert not adapt(sample(5, 800))
    assert not adapt(sample(6, 810, emeters=[{"is_valid": False, "total": 810}]))
    assert not adapt(sample(7, 820))


def test_cached_status_and_missing_device():
    adapt = adapter(example()).adapt
    assert not adapt(sample(0, 10, unixtime=START))
    assert not adapt(sample(1, 10, unixtime=START))
    assert not adapt(sample(2, 15, unixtime=START))
    assert not adapt(sample(3, 18, unixtime=START + 180))
    assert not adapt({**sample(4, 20), "devices": {}})
    assert not adapt(sample(5, 80))
    assert energy(adapt(sample(6, 81))) == pytest.approx(0.001)


def test_cloud_updated_takes_precedence_over_frozen_gen1_clock():
    adapt = adapter(example()).adapt

    def reading(i, total, age=12):
        updated = datetime.fromtimestamp(START + i * 60 - age, timezone.utc)
        return sample(i, total, _updated=updated.strftime("%Y-%m-%d %H:%M:%S"),
                      unixtime=START - 6 * 3600)

    assert not adapt(reading(0, 100))
    assert energy(adapt(reading(1, 101))) == pytest.approx(0.001)
    assert not adapt(reading(2, 101, age=72))
    assert not adapt(reading(3, 104))
    assert energy(adapt(reading(4, 105))) == pytest.approx(0.001)


@pytest.mark.parametrize("invalid", [None, 42, "not a timestamp", "2020-01-01 01:00:00"])
def test_invalid_or_stale_cloud_time_cannot_revive_cached_counters(invalid):
    adapt = adapter(example()).adapt
    assert not adapt(sample(0, 100, unixtime=START))
    assert not adapt(sample(1, 105, unixtime=START + 60, _updated=invalid))
    assert not adapt(sample(2, 110, unixtime=START + 120))


def test_batches():
    env = example()
    rules = {str(i): {"fetch_key": f"{i:06x}"} for i in range(21)}
    rules["duplicate"] = {"fetch_key": "00000A"}
    builder = cloud.ShellyCloudEndpointBuilder({"path": "unused"}, "test", env, rules, Mock(), "UTC")
    batches = asyncio.run(builder.build_endpoints())
    assert [len(b["ids"]) for b in batches] == [10, 10, 1]


@pytest.mark.parametrize("bad", [{"match_key": "relay.0"}, {"source_measurement_unit": "kW"},
                                  {"shelly_accumulation": "instant"}])
def test_bad_source_mapping(bad):
    env = example()
    mapping(env)["grid_energy_in_total"].update(bad)
    with pytest.raises(ValueError):
        adapter(env)


@pytest.mark.parametrize("url,key", [("http://x.shelly.cloud", "dummy"),
                                      ("https://x.shelly.cloud.example.com", "dummy"),
                                      ("https://x.shelly.cloud/relay", "dummy"),
                                      ("https://x.shelly.cloud", "")])
def test_reject_unsafe_connection(monkeypatch, url, key):
    monkeypatch.delenv("SHELLY_CLOUD_AUTH_KEY", raising=False)
    env = example()
    launcher = ShellyCloudTelemetryLauncher(Mock(), Mock(), Mock())
    conn = {"protocol_id": "AsyncHTTP", "connection_info": {
        "connection": {"url": url}, "credentials": {"auth_key": key}}}
    with pytest.raises(ValueError):
        asyncio.run(launcher.launch("shelly_cloud", conn, "em", env, mapping(env),
                                    {"frequency_seconds": 60}, AsyncMock(), Mock()))


@pytest.mark.parametrize("error", [aiohttp.ClientResponseError(None, (), status=401, message="secret"),
                                   aiohttp.ClientResponseError(None, (), status=429, message="secret"),
                                   TimeoutError("secret"), ValueError("secret")])
def test_error_no_leaks_or_retries(error):
    callback, logger = AsyncMock(), Mock()
    handler = cloud.ShellyCloudInputHandler(host="https://x.shelly.cloud", key="secret",
        batches=[{"ids": ["aabbcc"]}], gate=cloud.RequestGate(), frequency=60,
        offset=0, callback=callback, logger=logger)
    with patch.object(handler._connector, "request", side_effect=error) as post:
        asyncio.run(handler.poll())
    post.assert_awaited_once()
    assert callback.await_args.args[0]["devices"] == {}
    logger.warning.assert_called_once()
    assert "secret" not in repr(logger.mock_calls)
    if getattr(error, "status", None) == 401:
        assert "prefix" in logger.warning.call_args.args[0]


def test_probe(capsys):
    responses = [response([{"id": "aabbcc", "online": 1, "status": {"emeters": [{"total": n}]}}])
                 for n in (100, 105)]
    with (patch.object(cloud.AsyncHTTPConnector, "request", side_effect=responses) as post,
          patch.object(cloud, "time", wraps=cloud.time) as clock,
          patch.object(asyncio, "sleep", new_callable=AsyncMock)):
        clock.time.side_effect = [START] * 3 + [START + 60] * 3
        assert asyncio.run(probe("https://x.shelly.cloud", ["aabbcc"], "dummy"))
        assert post.await_count == 2
        out = capsys.readouterr().out
        assert "emeters.0.total: 5 Wh" in out
        assert "dummy" not in out
        assert "aabbcc" not in out


def test_probe_distinguishes_cached_status_from_authentication_failure(capsys):
    status = {"_updated": datetime.fromtimestamp(START, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
              "unixtime": START - 7200, "emeters": [{"total": 123}]}
    rows = [{"id": "aabbcc", "online": 1, "status": status}]
    with (patch.object(cloud.AsyncHTTPConnector, "request", side_effect=[response(rows), response(rows)]),
          patch.object(cloud, "time", wraps=cloud.time) as clock,
          patch.object(asyncio, "sleep", new_callable=AsyncMock)):
        clock.time.side_effect = [START] * 3 + [START + 60] * 3
        assert not asyncio.run(probe("https://x.shelly.cloud", ["aabbcc"], "dummy"))
    out = capsys.readouterr().out
    assert "same Cloud snapshot" in out
    assert "dummy" not in out
    assert " Wh" not in out


def test_shared_gate_limits_concurrent_environments():
    ready = Barrier(2, timeout=5)

    def simulate():
        launcher = ShellyCloudTelemetryLauncher(Mock(), Mock(), Mock())
        connector = AsyncMock()

        async def record(*args, **kwargs):
            return response(time.monotonic())

        connector.request.side_effect = record
        ready.wait()
        return asyncio.run(launcher._gate.get_status(connector, "dummy", {"ids": ["aabbcc"]}))

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(simulate) for _ in range(2)]
        first, second = sorted(future.result(timeout=6) for future in futures)
    assert second - first >= 1.0


def test_independent_channels_and_partial_phase_total():
    env = example("example-3em")
    convert = adapter(env)
    for i in range(2):
        data = sample(i, 0)
        data["devices"] = {"aabbccddee01": {"emeters": [
            {"total": 10*i}, {"total": 20*i}, {"total": 100*i, "is_valid": not i}]},
            "ddee01": {"emeters": [{"total": 5*i}]}}
        result = convert.adapt(data)
    result = DerivedSumApproach(env, 60, Mock()).handle(result, data["slot"])
    assert energy(result) == pytest.approx(0.03)
    assert result["grid"]["parameters"]["grid_energy_in_total"]["generated"] is True
    assert result["pv"]["parameters"]["pv_energy_out_total"]["values"][0]["value"] == pytest.approx(0.005)


@pytest.mark.parametrize("name,phases", [("example-em", 1), ("example-3em", 3)])
@pytest.mark.parametrize("pv_online", [True, False])
def test_energaize_processing(name, phases, pv_online):
    config = InstanceConfiguration(str(ROOT / "examples/shelly_cloud/percepta_instance_configuration.json"))
    env = example(name)
    convert = adapter(env)
    rules = mapping(env)
    device = rules["grid_energy_in_total" if phases == 1 else "grid_energy_in_l1"]["fetch_key"]
    pv = rules["pv_energy_out_total"]["fetch_key"]
    for i in range(2):
        data = sample(i, 0)
        data["devices"] = {
            device: {"emeters": [{"total": 100 + i*10, "total_returned": i*2}] * phases},
            pv: {"emeters": [{"total": 250 + i*5}]},
        }
        if not pv_online and i:
            del data["devices"][pv]
        result = convert.adapt(data)

    logger = Mock()
    settings = {"frequency_seconds": config.frequency_seconds, "timezone": config.timezone,
                "grace_period_seconds": config.grace_period_seconds}

    def logic(key):
        return load_class(config.integrated_logic[key], key, "test")(env, settings, logger)

    output = LogOutputHandler(logger)
    output.send = AsyncMock()
    service = DataProcessingService(
        DataIssueHandlingApproachesLauncher(logger).build_approaches(
            config.data_issue_handling_approaches, env, config.frequency_seconds),
        logic("combination_logic"), logic("data_derivation_logic"), output, settings, logger)

    async def run():
        async def during_grace(seconds):
            assert seconds == 15
            await service.receive_message({"payload": json.dumps(result)})

        with (patch.object(service, "_current_period_end", return_value=data["slot"]),
              patch("app.core.data_processing.data_processing_service.asyncio.sleep", during_grace)):
            await service.process_period()

    asyncio.run(run())
    output.send.assert_awaited_once()
    message = output.send.await_args.args[0]
    params = message["entities"]["grid"]["parameters"]
    assert params["grid_energy_in_total"]["final_values"][0]["value"] == pytest.approx(0.010 * phases)
    assert params["grid_power_in_total"]["final_values"][0]["value"] == pytest.approx(0.6 * phases)
    if not pv_online:
        solar = message["derived_data"]["solar_generation"]
        assert solar["values"] is None
        assert solar["generated"] is True
        assert message["derived_data"]["non_shiftable_load"]["generated"] is True
        return
    for key, expected in (("solar_generation", 0.3), ("non_shiftable_load", 0.48 * phases + 0.3)):
        quantity = message["derived_data"][key]
        assert quantity["measurement_unit"] == "kW"
        assert quantity["values"][0]["value"] == pytest.approx(expected)
        assert quantity["generated"] is False


def cloud_meter():
    from app.extension.telemetry_systems.shelly_cloud.intervals import MinuteAdapter
    env = example()
    mapping(env)["pv_energy_out_total"].update(fetch_key="aabbcc", match_key="emeters.1.total")
    return env, MinuteAdapter("office", env, mapping(env), Mock(), "Europe/Lisbon", 60)


def tick(seconds, total, age=0):
    return sample((seconds + age) // 60, total, unixtime=START + seconds, emeters=[
        {"total": total, "total_returned": 20}, {"total": 42}])


def test_partial_minutes_and_cache():
    _, m = cloud_meter()
    assert not m.adapt(tick(48, 20))
    assert not m.adapt(tick(48, 20, age=100))
    assert not m.adapt({"slot": sample(2, 0)["slot"], "devices": {}})
    first = m.adapt(tick(367, 26.1))
    vals = first["grid"]["parameters"]["grid_energy_in_total"]["values"]
    assert len(vals) == 5 and all(v["generated"] for v in vals)
    assert sum(v["value"] for v in vals) == pytest.approx(0.0061 * 300 / 319)
    assert not m.adapt(tick(200, 30))
    second = m.adapt(tick(480, 27.1))
    vals2 = second["grid"]["parameters"]["grid_energy_in_total"]["values"]
    assert len(vals2) == 2 and all(v["generated"] for v in vals2)
    assert sum(v["value"] for v in vals + vals2) == pytest.approx(0.0071 - 0.0061 * 12 / 319)
    assert not m.adapt(tick(480, 27.1))
    assert not m.adapt(tick(540, 2)).get("grid", {}).get("parameters", {}).get("grid_energy_in_total")
    result = m.adapt(tick(600, 4))
    assert energy(result) == pytest.approx(0.002)
    assert not result["grid"]["parameters"]["grid_energy_in_total"]["values"][0]["generated"]


def test_reconstructed_minutes_end_to_end():
    from app.extension.telemetry_systems.shelly_cloud.collection import MinuteProcessing
    env, m = cloud_meter()
    config = InstanceConfiguration(str(ROOT / "examples/shelly_cloud/percepta_instance_configuration.json"))
    settings = {"frequency_seconds": 60, "timezone": "Europe/Lisbon", "grace_period_seconds": 5}

    def logic(key):
        return load_class(config.integrated_logic[key], key, "test")(env, settings, Mock())

    out = LogOutputHandler(Mock())
    out.send = AsyncMock()
    service = MinuteProcessing(
        DataIssueHandlingApproachesLauncher(Mock()).build_approaches(
            ["missing_data", "duplicated_data", "out_of_order_data", "frequency_harmonisation", "derived_sum"],
            env, 60, Mock()),
        logic("combination_logic"), logic("data_derivation_logic"), out, settings, Mock())
    assert not m.adapt(tick(0, 5))
    data = m.adapt(tick(300, 10))
    async def consume():
        for rows in [data, data, m.adapt(tick(360, 12))]:
            await service.receive_message({"payload": json.dumps(rows)})
    asyncio.run(consume())
    assert out.send.await_count == 6
    for i, call in enumerate(out.send.await_args_list):
        msg = call.args[0]
        values = msg["entities"]["grid"]["parameters"]
        assert values["grid_energy_in_total"]["generated"] is (i < 5)
        assert values["grid_power_in_total"]["generated"] is (i < 5)
        assert values["grid_power_in_total"]["final_values"][0]["value"] == pytest.approx(0.06 if i<5 else 0.12)
        for key in ("non_shiftable_load", "solar_generation"):
            assert msg["derived_data"][key]["generated"] is (i < 5)
        end = datetime.strptime(msg["period_end"], "%Y-%m-%d %H:%M:%S %z")
        assert end.timestamp() == START + 60 * (i + 1)


def test_missing_clock_and_long_gap():
    _, m = cloud_meter()
    assert not m.adapt(tick(0, 0))
    assert not m.adapt(sample(1, 200))
    assert not m.adapt(tick(86460, 2000))
    assert energy(m.adapt(tick(86520, 2005))) == pytest.approx(.005)
