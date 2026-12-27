import hashlib
import ipaddress
import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from importlib.resources import files
from pathlib import Path
from urllib.parse import urlsplit


def utc_datetime(value: str) -> datetime:
    if not isinstance(value, str) or "T" not in value:
        raise ValueError("expected an ISO 8601 timestamp with a UTC offset")
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("timestamp must carry a UTC offset")
    return parsed.astimezone(UTC)


def iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class Policy:
    workers: int
    request_timeout_seconds: float
    retry_budget_seconds: float
    max_attempts: int
    backoff_seconds: float

    def __post_init__(self) -> None:
        for value in (self.workers, self.max_attempts):
            if type(value) is not int or value < 1:
                raise ValueError("workers and max_attempts must be positive integers")
        for value in (
            self.request_timeout_seconds,
            self.retry_budget_seconds,
            self.backoff_seconds,
        ):
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError("retry timing values must be finite positive numbers")


@dataclass(frozen=True)
class Scenario:
    source: dict
    policy: Policy

    @property
    def start(self) -> datetime:
        return utc_datetime(self.source["start_utc"])

    @property
    def end(self) -> datetime:
        return self.start + timedelta(minutes=self.source["window_minutes"])

    @property
    def stations(self) -> dict[str, int]:
        return self.source["stations"]

    @property
    def fingerprint(self) -> str:
        feed = {
            key: value
            for key, value in self.source.items()
            if key not in {"faults", "base_delay_seconds"}
        }
        data = json.dumps(feed, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(data).hexdigest()

    def slots(self, station: str) -> tuple[str, ...]:
        return tuple(
            iso(self.start + timedelta(minutes=offset))
            for offset in range(0, self.source["window_minutes"], self.stations[station])
        )


def load_config(path: Path | None = None) -> Scenario:
    resource = path if path is not None else files("station_monitor").joinpath("default.json")
    source = json.loads(resource.read_text(encoding="utf-8"))
    policy = Policy(**source.pop("collection"))
    scenario = Scenario(source, policy)
    for key in ("window_minutes", "page_size"):
        if type(source[key]) is not int or source[key] < 1:
            raise ValueError(f"{key} must be a positive integer")
    if not scenario.stations:
        raise ValueError("at least one station is required")
    for name, cadence in scenario.stations.items():
        if not name or not all(
            char.isascii() and (char.isalnum() or char == "-") for char in name
        ):
            raise ValueError(f"invalid station name {name!r}")
        if type(cadence) is not int or cadence < 1:
            raise ValueError(f"invalid reporting schedule for {name}")
    if scenario.end <= scenario.start:
        raise ValueError("the reporting window must end after it starts")
    return scenario


def loopback_url(value: str) -> str:
    url = urlsplit(value)
    if url.scheme != "http" or url.username or url.password or url.query or url.fragment:
        raise ValueError("use an HTTP URL with a literal loopback address")
    try:
        address = ipaddress.ip_address(url.hostname or "")
        url.port
    except ValueError as exc:
        raise ValueError("use an HTTP URL with a literal loopback address") from exc
    if not address.is_loopback:
        raise ValueError("the feed must use a loopback address")
    return value.rstrip("/")
