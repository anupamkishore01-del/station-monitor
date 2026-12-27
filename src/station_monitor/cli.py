import argparse
import asyncio
import json
import platform
import sqlite3
import sys
import tempfile
from dataclasses import asdict, replace
from pathlib import Path

import httpx

from .collector import Collector
from .config import Scenario, load_config
from .simulator import Simulator, serve
from .store import Store


def json_text(data) -> str:
    return json.dumps(data, indent=2, sort_keys=True) + "\n"


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json_text(data), encoding="utf-8", newline="\n")


async def collect(
    database: Path,
    scenario: Scenario,
    url: str,
    *,
    resume=False,
    workers=None,
    simulator=None,
    stop_after=None,
):
    policy = scenario.policy if workers is None else replace(scenario.policy, workers=workers)
    transport = None if simulator is None else httpx.ASGITransport(app=simulator)
    with Store(database, scenario) as store:
        metrics = await Collector(store, policy).run(
            url, resume=resume, transport=transport, stop_after=stop_after
        )
        return {"run": asdict(metrics), "stations": store.status()}


def export_data(database: Path, scenario: Scenario, csv: Path) -> Path:
    status_path = csv.with_suffix(".status.json")
    database = database.resolve()
    db_paths = {
        database,
        *(
            database.with_name(database.name + suffix)
            for suffix in ("-journal", "-wal", "-shm")
        ),
    }
    if csv.resolve() in db_paths or status_path.resolve() in db_paths:
        raise ValueError("export paths must differ from the database and its sidecars")
    with Store(database, scenario) as store, store.db:
        store.db.execute("BEGIN")
        store.export(csv)
        write_json(status_path, store.status())
    return status_path


async def demo(scenario: Scenario, parent: Path, stop_after: int):
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="demo-", dir=parent))
    database = output / "recovered.sqlite"
    reference_db = output / "clean.sqlite"
    url = "http://127.0.0.1"
    simulator = Simulator(scenario)
    healthy = replace(scenario, source={**scenario.source, "faults": {}})

    first = await collect(database, scenario, url, simulator=simulator, stop_after=stop_after)
    write_json(output / "interrupted.json", first)
    if not first["run"]["interrupted"]:
        raise ValueError(f"no interruption occurred; choose a smaller --stop-after ({output})")

    resumed = await collect(database, scenario, url, resume=True, simulator=simulator)
    write_json(output / "resumed.json", resumed)
    recovered = await collect(database, healthy, url, resume=True, simulator=Simulator(healthy))
    clean = await collect(reference_db, healthy, url, simulator=Simulator(healthy))
    write_json(output / "recovered.json", recovered)
    write_json(output / "clean.json", clean)

    recovered_csv = output / "recovered.csv"
    clean_csv = output / "clean.csv"
    export_data(database, healthy, recovered_csv)
    export_data(reference_db, healthy, clean_csv)
    match = recovered_csv.read_bytes() == clean_csv.read_bytes()
    complete = all(station["state"] == "complete" for station in recovered["stations"])
    return {
        "output": str(output.resolve()),
        "interrupted_after_pages": first["run"]["committed_pages"],
        "peak_active_requests_during_resume": resumed["run"]["peak_active_requests"],
        "failed_before_service_recovery": {
            station["station"]: station["reason"]
            for station in resumed["stations"]
            if station["state"] == "failed"
        },
        "all_stations_complete": complete,
        "csv_identical_to_clean_run": match,
        "observations": sum(station["observed"] for station in recovered["stations"]),
        "quarantined": sum(station["quarantined"] for station in recovered["stations"]),
    }


async def benchmark(scenario: Scenario, parent: Path):
    parent.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix="benchmark-", dir=parent))
    trials = []
    for workers, name in ((1, "serial"), (scenario.policy.workers, "bounded")):
        database = output / f"{name}.sqlite"
        simulator = Simulator(scenario)
        result = await collect(
            database, scenario, "http://127.0.0.1", workers=workers, simulator=simulator
        )
        trials.append(
            {
                "mode": name,
                "workers": workers,
                "simulator_peak_active_requests": simulator.peak_active,
                "simulator_requests": simulator.calls.total(),
                **result["run"],
            }
        )
    report = {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "sqlite": sqlite3.sqlite_version,
        "httpx": httpx.__version__,
        "transport": "HTTPX ASGITransport (in-process)",
        "seed": scenario.source["seed"],
        "scenario": scenario.fingerprint,
        "station_count": len(scenario.stations),
        "output": str(output.resolve()),
        "trials": trials,
    }
    write_json(output / "benchmark.json", report)
    return report


def parser() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(prog="station-monitor")
    cli.add_argument("--config", type=Path, help="scenario JSON (before the command)")
    commands = cli.add_subparsers(dest="command", required=True)

    server = commands.add_parser("serve", help="serve the simulator on loopback")
    server.add_argument("--port", type=int, default=8765)
    for name in ("collect", "resume"):
        command = commands.add_parser(name, help=f"{name} a local feed collection")
        command.add_argument("--db", type=Path, default=Path("artifacts/stations.sqlite"))
        command.add_argument("--url", default="http://127.0.0.1:8765")
        command.add_argument("--workers", type=int)
    for name in ("status", "export"):
        command = commands.add_parser(name, help=f"{name} committed observations")
        command.add_argument("--db", type=Path, default=Path("artifacts/stations.sqlite"))
        if name == "export":
            command.add_argument("--csv", type=Path, default=Path("artifacts/observations.csv"))
    for name in ("demo", "benchmark"):
        command = commands.add_parser(name, help=f"run the seeded local {name}")
        command.add_argument("--output", type=Path, default=Path("artifacts") / name)
        if name == "demo":
            command.add_argument("--stop-after", type=int, default=5)
    return cli


def main(argv: list[str] | None = None) -> int:
    cli = parser()
    args = cli.parse_args(argv)
    try:
        scenario = load_config(args.config)
        match args.command:
            case "serve":
                serve(scenario, args.port)
                return 0
            case "collect" | "resume":
                result = asyncio.run(
                    collect(
                        args.db,
                        scenario,
                        args.url,
                        resume=args.command == "resume",
                        workers=args.workers,
                    )
                )
                print(json_text(result), end="")
                return int(any(station["state"] == "failed" for station in result["stations"]))
            case "status":
                with Store(args.db, scenario) as store:
                    print(json_text(store.status()), end="")
            case "export":
                status_path = export_data(args.db, scenario, args.csv)
                print(json_text({"csv": str(args.csv), "status": str(status_path)}), end="")
            case "demo":
                result = asyncio.run(demo(scenario, args.output, args.stop_after))
                print(json_text(result), end="")
                return int(
                    not (
                        result["csv_identical_to_clean_run"] and result["all_stations_complete"]
                    )
                )
            case "benchmark":
                print(json_text(asyncio.run(benchmark(scenario, args.output))), end="")
    except KeyboardInterrupt:
        print(
            "Collection interrupted. Committed checkpoints are available for resume.",
            file=sys.stderr,
        )
        return 130
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
        print(f"{cli.prog}: {exc}", file=sys.stderr)
        return 2
    return 0
