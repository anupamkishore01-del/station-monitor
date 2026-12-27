import csv
import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from .config import Scenario, iso, utc_datetime

SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata (
    key TEXT PRIMARY KEY, value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stations (
    station TEXT PRIMARY KEY,
    next_cursor TEXT DEFAULT '',
    last_good_cursor TEXT,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','failed','complete')),
    reason TEXT,
    retries INTEGER NOT NULL DEFAULT 0,
    pages INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS observations (
    station TEXT NOT NULL REFERENCES stations,
    timestamp_utc TEXT NOT NULL,
    temperature_c REAL NOT NULL,
    rainfall_mm REAL NOT NULL,
    PRIMARY KEY (station, timestamp_utc)
);
CREATE TABLE IF NOT EXISTS visited_cursors (
    station TEXT NOT NULL REFERENCES stations,
    cursor TEXT NOT NULL,
    PRIMARY KEY (station, cursor)
);
CREATE TABLE IF NOT EXISTS quarantine (
    station TEXT NOT NULL REFERENCES stations,
    page_cursor TEXT NOT NULL,
    row_index INTEGER NOT NULL,
    reason TEXT NOT NULL,
    payload TEXT NOT NULL,
    PRIMARY KEY (station, page_cursor, row_index)
);
"""


class PaginationLoop(ValueError):
    pass


@dataclass(frozen=True)
class ValidRow:
    timestamp: str
    temperature: float
    rainfall: float


def validate_row(raw: object, slots: set[str]) -> ValidRow:
    if not isinstance(raw, dict):
        raise ValueError("observation must be an object")
    for key in ("timestamp", "temperature_c", "rainfall_mm"):
        if key not in raw:
            raise ValueError(f"missing field {key}")
    try:
        timestamp = iso(utc_datetime(raw["timestamp"]))
    except ValueError as exc:
        raise ValueError("invalid UTC timestamp") from exc
    if timestamp not in slots:
        raise ValueError("timestamp outside the station reporting schedule")
    temperature, rainfall = raw["temperature_c"], raw["rainfall_mm"]
    if type(temperature) not in (int, float) or not -90 <= temperature <= 65:
        raise ValueError("temperature_c must be a number between -90 and 65")
    if type(rainfall) not in (int, float) or not 0 <= rainfall <= 1000:
        raise ValueError("rainfall_mm must be a number between 0 and 1000")
    return ValidRow(timestamp, temperature, rainfall)


class Store:
    def __init__(self, path: Path, scenario: Scenario):
        self.scenario = scenario
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, timeout=5)
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute("PRAGMA foreign_keys = ON")
            self.db.execute("PRAGMA synchronous = FULL")
            self.db.executescript(SCHEMA)
            with self.transaction():
                self.db.execute(
                    "INSERT OR IGNORE INTO metadata VALUES ('scenario', ?)",
                    (scenario.fingerprint,),
                )
                actual = self.db.execute(
                    "SELECT value FROM metadata WHERE key = 'scenario'"
                ).fetchone()[0]
                if actual != scenario.fingerprint:
                    raise ValueError(
                        "database scenario differs from the supplied configuration"
                    )
                self.db.executemany(
                    "INSERT OR IGNORE INTO stations (station) VALUES (?)",
                    ((station,) for station in scenario.stations),
                )
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.db.close()

    @contextmanager
    def transaction(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield

    def jobs(self, resume: bool) -> list[sqlite3.Row]:
        return self.db.execute(
            """SELECT station, next_cursor FROM stations
               WHERE state = 'pending' OR (? AND state = 'failed') ORDER BY station""",
            (resume,),
        ).fetchall()

    def add_retry(self, station: str) -> None:
        with self.db:
            self.db.execute(
                "UPDATE stations SET retries = retries + 1 WHERE station = ?", (station,)
            )

    def fail(self, station: str, cursor: str, reason: str) -> None:
        with self.db:
            self.db.execute(
                "UPDATE stations SET state = 'failed', reason = ? WHERE station = ? AND next_cursor = ?",
                (reason, station, cursor),
            )

    def quarantine(self, station: str, cursor: str, index: int, raw: object, reason: str):
        self.db.execute(
            "INSERT INTO quarantine VALUES (?, ?, ?, ?, ?)",
            (station, cursor, index, reason, json.dumps(raw, sort_keys=True)),
        )

    def commit_page(
        self, station: str, cursor: str, following: str | None, observations: list
    ) -> bool:
        slots = set(self.scenario.slots(station))
        with self.transaction():
            current = self.db.execute(
                "SELECT next_cursor FROM stations WHERE station = ?", (station,)
            ).fetchone()[0]
            if current != cursor:
                return False

            if following is not None:
                seen = self.db.execute(
                    "SELECT 1 FROM visited_cursors WHERE station = ? AND cursor = ?",
                    (station, following),
                ).fetchone()
                if seen or following == cursor:
                    raise PaginationLoop(f"pagination loop at cursor {following}")
                self.db.execute(
                    "INSERT INTO visited_cursors VALUES (?, ?)", (station, following)
                )

            for index, raw in enumerate(observations):
                try:
                    row = validate_row(raw, slots)
                except ValueError as exc:
                    self.quarantine(station, cursor, index, raw, str(exc))
                    continue
                existing = self.db.execute(
                    """SELECT temperature_c, rainfall_mm FROM observations
                       WHERE station = ? AND timestamp_utc = ?""",
                    (station, row.timestamp),
                ).fetchone()
                if existing is None:
                    self.db.execute(
                        "INSERT INTO observations VALUES (?, ?, ?, ?)",
                        (station, row.timestamp, row.temperature, row.rainfall),
                    )
                elif tuple(existing) != (row.temperature, row.rainfall):
                    self.quarantine(
                        station,
                        cursor,
                        index,
                        raw,
                        "conflicting values (first accepted values retained)",
                    )

            # No await occurs between the inserts, checkpoint update, and commit.
            self.db.execute(
                """UPDATE stations
                   SET next_cursor = ?, last_good_cursor = ?, state = ?, reason = NULL, pages = pages + 1
                   WHERE station = ?""",
                (following, cursor, "complete" if following is None else "pending", station),
            )
        return True

    def status(self) -> list[dict]:
        rows = self.db.execute(
            """SELECT s.*, o.observed, o.latest_utc, q.quarantined FROM stations s
               LEFT JOIN (
                   SELECT station, COUNT(*) AS observed, MAX(timestamp_utc) AS latest_utc
                   FROM observations GROUP BY station
               ) o USING (station)
               LEFT JOIN (
                   SELECT station, COUNT(*) AS quarantined FROM quarantine GROUP BY station
               ) q USING (station)
               ORDER BY s.station"""
        )
        result = []
        for row in rows:
            entry = dict(row)
            name = row["station"]
            expected = len(self.scenario.slots(name))
            observed = row["observed"] or 0
            latest = utc_datetime(row["latest_utc"]) if row["latest_utc"] else None
            freshness = (self.scenario.end - latest).total_seconds() if latest else None
            entry.update(
                cadence_minutes=self.scenario.stations[name],
                expected=expected,
                observed=observed,
                coverage_ratio=round(observed / expected, 6),
                missing=expected - observed if row["state"] == "complete" else None,
                unresolved=0 if row["state"] == "complete" else expected - observed,
                quarantined=row["quarantined"] or 0,
                freshness_seconds=freshness,
            )
            result.append(entry)
        return result

    def export(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow(("station", "timestamp_utc", "temperature_c", "rainfall_mm"))
            writer.writerows(
                self.db.execute(
                    """SELECT station, timestamp_utc, temperature_c, rainfall_mm
                       FROM observations ORDER BY station, timestamp_utc"""
                )
            )
