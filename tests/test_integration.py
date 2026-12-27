import asyncio
import csv
import json
import socket
from dataclasses import replace

import pytest
import uvicorn

from station_monitor.cli import collect, demo, export_data
from station_monitor.config import load_config, loopback_url
from station_monitor.simulator import Simulator


@pytest.mark.asyncio
async def test_demo_resume_matches_clean_with_unique_observations(tmp_path):
    result = await demo(load_config(), tmp_path, 5)
    assert result["interrupted_after_pages"] == 5
    assert result["all_stations_complete"]
    assert result["csv_identical_to_clean_run"]
    assert result["failed_before_service_recovery"] == {
        "ironside-cliff": "malformed JSON response",
        "juniper-flat": "invalid next cursor",
    }
    assert result["observations"] == 60
    assert result["quarantined"] == 3
    folder = next(tmp_path.glob("demo-*"))
    with (folder / "recovered.csv").open(newline="") as source:
        keys = [(row["station"], row["timestamp_utc"]) for row in csv.DictReader(source)]
    assert keys == sorted(set(keys))
    status = json.loads((folder / "recovered.status.json").read_text())
    stations = {row["station"]: row for row in status}
    assert [
        stations[name]["expected"] for name in ("alder-ridge", "bracken-bay", "cinder-pass")
    ] == [12, 6, 4]
    assert stations["heather-bank"]["missing"] == 1
    assert stations["heather-bank"]["quarantined"] == 0
    assert stations["alder-ridge"]["freshness_seconds"] == 300
    resumed = json.loads((folder / "resumed.json").read_text())
    pending = {row["station"]: row for row in resumed["stations"]}
    assert pending["ironside-cliff"]["missing"] is None
    assert pending["ironside-cliff"]["unresolved"] == 3


@pytest.mark.asyncio
async def test_real_http_loopback_collect_and_export(tmp_path):
    scenario = load_config()
    scenario = replace(
        scenario,
        source={**scenario.source, "stations": {"alder-ridge": 5}, "base_delay_seconds": 0},
        policy=replace(scenario.policy, request_timeout_seconds=2, retry_budget_seconds=3),
    )
    simulator = Simulator(scenario)
    config = uvicorn.Config(
        simulator,
        interface="asgi3",
        lifespan="off",
        ws="none",
        log_level="error",
    )
    database = tmp_path / "loopback.sqlite"
    server = uvicorn.Server(config)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(3):
                while not server.started:
                    await asyncio.sleep(0.01)
                result = await collect(database, scenario, f"http://127.0.0.1:{port}")
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, timeout=3)
    assert simulator.active == 0
    assert result["run"]["requests"] == 5
    assert result["stations"][0]["observed"] == 12
    csv_path = tmp_path / "loopback.csv"
    status_path = export_data(database, scenario, csv_path)
    assert csv_path.read_text().count("\n") == 13
    assert json.loads(status_path.read_text())[0]["state"] == "complete"


def test_feed_endpoint_must_be_literal_loopback():
    assert loopback_url("http://127.0.0.1:8000/") == "http://127.0.0.1:8000"
    assert loopback_url("http://[::1]:8000") == "http://[::1]:8000"
    for url in ("http://example.org", "http://localhost:8000", "http://192.0.2.2"):
        with pytest.raises(ValueError, match="loopback"):
            loopback_url(url)
