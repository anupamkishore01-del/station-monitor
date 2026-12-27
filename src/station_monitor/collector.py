import asyncio
import random
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

from .config import Policy, loopback_url
from .simulator import CURSOR
from .store import PaginationLoop, Store

RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}


class PageError(ValueError):
    pass


class DemoInterrupt(Exception):
    pass


@dataclass(frozen=True)
class Runtime:
    monotonic: Callable[[], float] = time.monotonic
    utcnow: Callable[[], datetime] = lambda: datetime.now(UTC)
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


@dataclass
class StationMetrics:
    requests: int = 0
    retries: int = 0
    elapsed_seconds: float = 0


@dataclass
class RunMetrics:
    requests: int = 0
    peak_active_requests: int = 0
    committed_pages: int = 0
    interrupted: bool = False
    elapsed_seconds: float = 0
    stations: dict[str, StationMetrics] = field(default_factory=dict)


def retry_after(value: str | None, now: datetime) -> float | None:
    if value is None:
        return None
    value = value.strip()
    if re.fullmatch(r"[0-9]+", value):
        return float(value)
    try:
        moment = parsedate_to_datetime(value)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=UTC)
        return max(0.0, (moment - now).total_seconds())
    except (ValueError, TypeError, OverflowError):
        return None


def decode_page(response: httpx.Response) -> tuple[str | None, list]:
    try:
        payload = response.json()
    except (ValueError, UnicodeError) as exc:
        raise PageError("malformed JSON response") from exc
    if not isinstance(payload, dict) or not isinstance(payload.get("observations"), list):
        raise PageError("invalid page: expected an observations array")
    if "next_cursor" not in payload:
        raise PageError("invalid page: missing next_cursor")
    following = payload["next_cursor"]
    if following is not None and (
        not isinstance(following, str) or not CURSOR.fullmatch(following)
    ):
        raise PageError("invalid next cursor")
    return following, payload["observations"]


class Collector:
    def __init__(self, store: Store, policy: Policy, runtime: Runtime = Runtime()):
        self.store = store
        self.policy = policy
        self.runtime = runtime
        self.metrics = RunMetrics()
        self.active = 0

    async def fetch(self, client, station, cursor, rng, metrics):
        policy = self.policy
        clock = self.runtime.monotonic
        deadline = clock() + policy.retry_budget_seconds
        backoff = policy.backoff_seconds
        reason = "deadline reached"

        for attempt in range(1, policy.max_attempts + 1):
            remaining = deadline - clock()
            if remaining <= 0:
                break
            if attempt > 1:
                self.store.add_retry(station)
                metrics.retries += 1
            self.active += 1
            self.metrics.peak_active_requests = max(
                self.metrics.peak_active_requests, self.active
            )
            metrics.requests += 1
            self.metrics.requests += 1
            wait_hint = None
            try:
                timeout = min(policy.request_timeout_seconds, remaining)
                async with asyncio.timeout(timeout):
                    response = await client.get(
                        f"stations/{station}", params={"cursor": cursor}, timeout=timeout
                    )
            except (TimeoutError, httpx.TimeoutException):
                reason = "request timed out"
            except (httpx.NetworkError, httpx.RemoteProtocolError) as exc:
                reason = f"transport error ({type(exc).__name__})"
            except httpx.RequestError as exc:
                raise PageError(f"permanent transport error ({type(exc).__name__})") from exc
            else:
                if clock() >= deadline:
                    reason = "request exceeded the page deadline"
                    break
                if response.status_code == 200:
                    return decode_page(response)
                if response.status_code not in RETRYABLE_STATUS:
                    raise PageError(f"permanent HTTP {response.status_code}")
                reason = f"HTTP {response.status_code}"
                if response.status_code in (429, 503):
                    wait_hint = retry_after(
                        response.headers.get("Retry-After"), self.runtime.utcnow()
                    )
            finally:
                self.active -= 1

            if attempt == policy.max_attempts:
                raise PageError(f"retry budget exhausted (attempt limit): {reason}")
            delay = min(policy.retry_budget_seconds, backoff * rng.uniform(0.75, 1.25))
            if wait_hint is not None:
                delay = max(delay, wait_hint)
            if delay >= deadline - clock():
                break
            await self.runtime.sleep(delay)
            backoff = min(backoff * 2, policy.retry_budget_seconds)
        raise PageError(f"retry budget exhausted (deadline): {reason}")

    async def station(self, client, name, cursor, stop_after):
        metrics = self.metrics.stations[name] = StationMetrics()
        started = self.runtime.monotonic()
        rng = random.Random(f"{self.store.scenario.source['seed']}:{name}:retry")
        try:
            while cursor is not None:
                following, rows = await self.fetch(client, name, cursor, rng, metrics)
                if self.metrics.committed_pages == stop_after:
                    return
                if not self.store.commit_page(name, cursor, following, rows):
                    return
                self.metrics.committed_pages += 1
                if self.metrics.committed_pages == stop_after:
                    raise DemoInterrupt
                cursor = following
        except (PageError, PaginationLoop) as exc:
            self.store.fail(name, cursor, str(exc))
        finally:
            metrics.elapsed_seconds = self.runtime.monotonic() - started

    async def run(
        self,
        base_url: str,
        *,
        resume: bool = False,
        stop_after: int | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> RunMetrics:
        if stop_after is not None and stop_after < 1:
            raise ValueError("stop_after must be positive")
        self.metrics = RunMetrics()
        jobs = self.store.jobs(resume)
        pending = iter(jobs)
        started = self.runtime.monotonic()
        limits = httpx.Limits(
            max_connections=self.policy.workers, max_keepalive_connections=self.policy.workers
        )
        async with httpx.AsyncClient(
            base_url=loopback_url(base_url) + "/",
            transport=transport,
            limits=limits,
            trust_env=False,
        ) as client:

            async def worker():
                for name, cursor in pending:
                    if self.metrics.committed_pages == stop_after:
                        return
                    await self.station(client, name, cursor, stop_after)

            try:
                async with asyncio.TaskGroup() as group:
                    for _ in range(min(len(jobs), self.policy.workers)):
                        group.create_task(worker())
            except* DemoInterrupt:
                self.metrics.interrupted = True
        self.metrics.elapsed_seconds = self.runtime.monotonic() - started
        return self.metrics
