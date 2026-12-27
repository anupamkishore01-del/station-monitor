import sqlite3
import subprocess
import sys

import pytest

from station_monitor.config import load_config
from station_monitor.store import Store


def observation(scenario, index=0, temperature=1):
    return {
        "timestamp": scenario.slots("alder-ridge")[index],
        "temperature_c": temperature,
        "rainfall_mm": 0,
    }


def test_duplicate_conflict_and_quarantine(tmp_path):
    scenario = load_config()
    station = "alder-ridge"
    first = observation(scenario)
    with Store(tmp_path / "duplicates.sqlite", scenario) as store:
        store.commit_page(station, "", "p:1", [first])
        store.commit_page(
            station,
            "p:1",
            None,
            [
                {**first, "timestamp": first["timestamp"].replace("Z", "+00:00")},
                observation(scenario, temperature=2),
                {**first, "timestamp": "2025-02-30T12:00:00Z"},
                {**observation(scenario, 1), "rainfall_mm": True},
                {"timestamp": scenario.slots(station)[2]},
            ],
        )
        stored = store.db.execute("SELECT temperature_c FROM observations").fetchall()
        reasons = store.db.execute(
            "SELECT reason FROM quarantine ORDER BY row_index"
        ).fetchall()
        status = store.status()[0]
    assert [tuple(row) for row in stored] == [(1.0,)]
    assert [row[0] for row in reasons] == [
        "conflicting values (first accepted values retained)",
        "invalid UTC timestamp",
        "rainfall_mm must be a number between 0 and 1000",
        "missing field temperature_c",
    ]
    assert status["missing"] == 11
    assert status["quarantined"] == 4


def test_transaction_rolls_back_at_checkpoint_and_can_replay(tmp_path):
    scenario = load_config()
    database = tmp_path / "rollback.sqlite"
    station = "alder-ridge"
    rows = [observation(scenario), {}]
    with Store(database, scenario) as store:
        store.db.execute(
            """CREATE TEMP TRIGGER reject_checkpoint BEFORE UPDATE OF next_cursor ON stations
               BEGIN SELECT RAISE(ABORT, 'forced checkpoint failure'); END"""
        )
        with pytest.raises(sqlite3.IntegrityError, match="forced checkpoint failure"):
            store.commit_page(station, "", "p:1", rows)
    with Store(database, scenario) as store:
        assert store.status()[0]["next_cursor"] == ""
        for table in ("observations", "quarantine", "visited_cursors"):
            assert store.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] == 0
        assert store.commit_page(station, "", "p:1", rows)
        assert not store.commit_page(station, "", "p:1", rows)
        status = store.status()[0]
    assert (status["observed"], status["quarantined"], status["pages"]) == (1, 1, 1)


def test_process_exit_after_insert_before_checkpoint(tmp_path):
    database = tmp_path / "process-stop.sqlite"
    program = """
import os
import sys
from pathlib import Path
from station_monitor.config import load_config
from station_monitor.store import Store

scenario = load_config()
with Store(Path(sys.argv[1]), scenario) as store:
    store.db.create_function("terminate", 0, lambda: os._exit(91))
    store.db.execute(
        '''CREATE TEMP TRIGGER stop_process BEFORE UPDATE OF next_cursor ON stations
           BEGIN SELECT terminate(); END'''
    )
    station = "alder-ridge"
    row = {"timestamp": scenario.slots(station)[0], "temperature_c": 1, "rainfall_mm": 0}
    store.commit_page(station, "", "p:1", [row])
"""
    result = subprocess.run([sys.executable, "-c", program, str(database)], timeout=15)
    assert result.returncode == 91
    scenario = load_config()
    with Store(database, scenario) as store:
        before = store.status()[0]
        assert (before["observed"], before["next_cursor"]) == (0, "")
        assert store.commit_page("alder-ridge", "", "p:1", [observation(scenario)])
        after = store.status()[0]
    assert (after["observed"], after["next_cursor"]) == (1, "p:1")
