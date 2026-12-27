import asyncio
import sqlite3
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest

from station_monitor.collector import Collector, Runtime, retry_after
from station_monitor.config import load_config
from station_monitor.store import Store

URL = "http://127.0.0.1"


def fixture_scenario(count=1, **policy):
    scenario = load_config()
    return replace(
        scenario,
        source={**scenario.source, "stations": dict(list(scenario.stations.items())[:count])},
        policy=replace(scenario.policy, **policy),
    )


def page(cursor=None, *rows):
    return httpx.Response(200, json={"observations": rows, "next_cursor": cursor})


@pytest.mark.asyncio
async def test_shared_pool_bounds_active_requests(tmp_path):
    scenario = fixture_scenario(8, workers=3, request_timeout_seconds=2)
    gated = asyncio.Event()
    release = asyncio.Event()
    active = peak = 0

    async def handler(request):
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        if active == 3:
            gated.set()
        try:
            await release.wait()
            return page()
        finally:
            active -= 1

    with Store(tmp_path / "bounded.sqlite", scenario) as store:
        collector = Collector(store, scenario.policy)
        async with asyncio.TaskGroup() as group:
            task = group.create_task(collector.run(URL, transport=httpx.MockTransport(handler)))
            async with asyncio.timeout(2):
                await gated.wait()
            assert active == 3
            release.set()
        metrics = task.result()
        assert metrics.peak_active_requests == peak == 3
        assert metrics.requests == 8
        assert metrics.committed_pages == 8
        assert all(entry["state"] == "complete" for entry in store.status())
        assert active == 0


NOW = datetime(2025, 1, 15, 12, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("10", 10),
        (" 0 ", 0),
        ("Wed, 15 Jan 2025 12:00:04 GMT", 4),
        ("Wed, 15 Jan 2025 11:59:59 GMT", 0),
        ("-1", None),
        ("0.5", None),
        ("invalid", None),
        (None, None),
    ],
)
def test_retry_after(header, expected):
    assert retry_after(header, NOW) == expected


@pytest.mark.parametrize(
    ("budget", "attempts", "header", "failures", "requests", "outcome"),
    [
        (2, 4, "1", 1, 2, "complete"),
        (1, 4, "1", 1, 1, "deadline"),
        (2, 3, None, 5, 3, "attempt limit"),
    ],
)
@pytest.mark.asyncio
async def test_retry_budget(tmp_path, budget, attempts, header, failures, requests, outcome):
    scenario = fixture_scenario(retry_budget_seconds=budget, max_attempts=attempts)
    sleeps = []
    calls = 0

    async def sleep(delay):
        sleeps.append(delay)

    async def handler(request):
        nonlocal calls
        calls += 1
        if calls > failures:
            return page()
        if header:
            return httpx.Response(429, headers={"Retry-After": header})
        return httpx.Response(503)

    runtime = Runtime(lambda: sum(sleeps), lambda: NOW, sleep)
    with Store(tmp_path / "retries.sqlite", scenario) as store:
        metrics = await Collector(store, scenario.policy, runtime).run(
            URL, transport=httpx.MockTransport(handler)
        )
        station = store.status()[0]
    assert metrics.requests == calls == requests
    assert station["retries"] == requests - 1
    if outcome == "complete":
        assert station["state"] == "complete"
        assert sleeps == [1]
    else:
        assert station["state"] == "failed"
        assert outcome in station["reason"]
        assert station["next_cursor"] == ""
    if outcome == "attempt limit":
        assert 0.03 <= sleeps[0] <= 0.05
        assert 0.06 <= sleeps[1] <= 0.10
    if outcome == "deadline":
        assert not sleeps


@pytest.mark.asyncio
async def test_cancellation_closes_transport_and_preserves_checkpoint(tmp_path):
    scenario = fixture_scenario(request_timeout_seconds=5, retry_budget_seconds=5)
    entered = asyncio.Event()
    finalized = asyncio.Event()
    station = next(iter(scenario.stations))

    class Transport(httpx.AsyncBaseTransport):
        closed = False

        async def handle_async_request(self, request):
            if request.url.params["cursor"] == "":
                return page(
                    "p:1",
                    {
                        "timestamp": scenario.slots(station)[0],
                        "temperature_c": 1,
                        "rainfall_mm": 0,
                    },
                )
            entered.set()
            try:
                await asyncio.Event().wait()
            finally:
                finalized.set()

        async def aclose(self):
            self.closed = True

    transport = Transport()
    database = tmp_path / "cancelled.sqlite"
    with Store(database, scenario) as store:
        collector = Collector(store, scenario.policy)
        task = asyncio.create_task(collector.run(URL, transport=transport))
        try:
            async with asyncio.timeout(2):
                await entered.wait()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert collector.active == 0
    assert transport.closed and finalized.is_set()

    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        store.db.execute("SELECT 1")
    with Store(database, scenario) as reopened:
        status = reopened.status()[0]
        assert (status["next_cursor"], status["last_good_cursor"], status["observed"]) == (
            "p:1",
            "",
            1,
        )
        result = await Collector(reopened, scenario.policy).run(
            URL, resume=True, transport=httpx.MockTransport(lambda request: page())
        )
        assert result.requests == 1
        assert reopened.status()[0]["state"] == "complete"


@pytest.mark.asyncio
async def test_pagination_loop_is_persisted_and_isolated(tmp_path):
    scenario = fixture_scenario(2)
    first, second = scenario.stations
    database = tmp_path / "loop.sqlite"

    async def handler(request):
        if request.url.path.endswith(first):
            current = request.url.params["cursor"]
            return page({"": "p:1", "p:1": "p:2", "p:2": "p:1"}[current])
        assert request.url.path.endswith(second)
        return page()

    with Store(database, scenario) as store:
        result = await Collector(store, scenario.policy).run(
            URL, stop_after=2, transport=httpx.MockTransport(handler)
        )
        assert result.interrupted
    with Store(database, scenario) as store:
        await Collector(store, scenario.policy).run(
            URL, resume=True, transport=httpx.MockTransport(handler)
        )
        loop, fine = store.status()
    assert loop["reason"] == "pagination loop at cursor p:1"
    assert (loop["last_good_cursor"], loop["next_cursor"], loop["pages"]) == ("p:1", "p:2", 2)
    assert fine["state"] == "complete"


@pytest.mark.asyncio
async def test_request_timeout_retries_without_exceeding_deadline(tmp_path):
    scenario = fixture_scenario(request_timeout_seconds=0.16, retry_budget_seconds=0.2)
    elapsed = 0.0
    timeouts = []

    async def handler(request):
        nonlocal elapsed
        timeout = request.extensions["timeout"]["read"]
        timeouts.append(timeout)
        if len(timeouts) == 1:
            elapsed += 0.16
            raise httpx.ReadTimeout("simulated timeout", request=request)
        return page()

    async def sleep(delay):
        nonlocal elapsed
        elapsed += delay

    policy = replace(scenario.policy, backoff_seconds=0.01)
    with Store(tmp_path / "timeout.sqlite", scenario) as store:
        result = await Collector(
            store, policy, Runtime(lambda: elapsed, lambda: NOW, sleep)
        ).run(URL, transport=httpx.MockTransport(handler))
        assert store.status()[0]["state"] == "complete"
    assert result.requests == 2
    assert timeouts[0] == 0.16
    assert 0 < timeouts[1] < 0.04
