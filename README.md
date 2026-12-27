# Station Feed Monitor

Station Feed Monitor is a Python 3.12 CLI for collecting paginated weather observations from ten fictional stations. The feeds, reporting schedules, and measurements are simulated. Collection runs in process or over HTTP loopback.

## Run the worked example

Open PowerShell in the extracted `station-monitor` folder. These commands use the virtual environment directly, including when the folder path contains spaces.

```powershell
py -3.12 -m venv .venv
& ".\.venv\Scripts\python.exe" -m pip install -r requirements.txt
& ".\.venv\Scripts\python.exe" -m pip install --no-build-isolation --no-deps -e .
& ".\.venv\Scripts\station-monitor.exe" demo
```

The demo creates a fresh run folder under `artifacts/demo`. It interrupts collection after five committed pages and reopens SQLite to resume. It records two permanent page failures before simulating service recovery and resuming the failed stations. It then compares the recovered CSV byte for byte with an uninterrupted collection whose transport has no injected faults. The reference uses the same scheduled gaps and invalid observations. The default scenario yields 60 unique observations and three quarantined rows. See [recorded evidence](docs/evidence.md).

### Use a loopback feed

In a second PowerShell window opened in the same folder, run the simulator. Leave it running while executing the remaining commands in the first window.

```powershell
& ".\.venv\Scripts\station-monitor.exe" --config "examples/scenario.json" serve
```

```powershell
$StationMonitor = ".\.venv\Scripts\station-monitor.exe"
& $StationMonitor --config "examples/scenario.json" collect --workers 4
& $StationMonitor --config "examples/scenario.json" status
& $StationMonitor --config "examples/scenario.json" export --csv "artifacts\weather observations.csv"
& $StationMonitor --config "examples/scenario.json" resume
```

`collect` processes pending stations. `resume` includes failed stations at their saved checkpoints. With the example server, Ironside Cliff and Juniper Flat fail until their response faults are removed. To simulate service recovery by hand, copy the example JSON, replace its top-level `faults` object with `{}`, stop the server with Ctrl+C, and start it with the copied config. Use that config for `resume`. The default database is `artifacts/stations.sqlite`. Set `--db` to use another database. Collection returns exit code 1 if any station remains failed, 2 for command or configuration errors, and 130 on Ctrl+C.

The CSV is sorted by station and UTC timestamp. It contains temperature in Celsius and interval rainfall in millimetres. The accompanying `.status.json` lists the latest accepted timestamp and its age at the **end of the simulated window**, plus expected slots, accepted observations, coverage, and quarantined rows. For a completed station, `missing` counts expected slots with no accepted observation. For a failed or pending station, `unresolved` counts uncovered slots that may still be collectible. Heather Bank completes with a scheduled observation absent from the feed. An invalid or conflicting row is logged in SQLite's `quarantine` table with its page cursor, row index, reason, and raw payload.

## How it works

```mermaid
flowchart LR
    A[Local ASGI simulator] -->|One shared HTTPX client| B[Bounded asyncio workers]
    B -->|Page and next cursor| C[One SQLite transaction]
    C --> D[Accepted rows]
    C --> E[Quarantined rows]
    C --> F[Cursor and station state]
    D --> G[Sorted CSV and station status]
    F -->|Resume at saved cursor| B
```

- Each worker handles one station at a time. Client requests are limited by the number of workers. Transport errors, timeouts, and selected temporary HTTP statuses can retry. Malformed pages and invalid or repeated cursors fail the station and preserve its checkpoint.
- The default is **four attempts per page, including the initial request**, up to **1.5 seconds total per page** and **160 ms per request**. Four attempts permit three retries for short local faults. The total budget leaves room for the simulator's one-second rate limit while bounding a stalled station. Backoff doubles from 40 ms with seeded jitter between 75% and 125%. For HTTP 429 and 503, a valid `Retry-After` in seconds or HTTP-date sets a minimum delay. If the next request cannot start within budget, collection records the exhaustion reason and moves on.
- SQLite enforces one accepted observation per station and UTC timestamp. Exact duplicates leave the first row in place. Conflicting values also keep the first row and quarantine the later one. `next_cursor` is the checkpoint for fetching, while `last_good_cursor` identifies the last committed page. An empty string represents the first page.

### Personalize the reporting schedules

In [examples/scenario.json](examples/scenario.json), change the `stations` mappings. The project defaults give Alder Ridge 5 minutes, Bracken Bay 10, and Cinder Pass 15. That yields 12, 6, and 4 slots respectively in the 60-minute window. The packaged defaults live in [default.json](src/station_monitor/default.json), and [config.py](src/station_monitor/config.py) calculates the slots. The config also controls the seed, page size, fixture faults, and retry policy. Use a fresh database after changing the schedule, seed, or other feed data settings.

Simulator faults are keyed by station and zero-based page number. A list gives the fault for each successive request to that page, followed by normal responses. A string applies on every request. Supported response faults include `delayed`, `unavailable`, `rate_limited`, `malformed`, `not_found`, `invalid_cursor`, and `loop`. `missing_slots` and `row_faults` use zero-based schedule slots. The seed controls the generated readings and retry jitter.

For a custom schedule, try changing Alder Ridge to 6 minutes, Bracken Bay to 12, and Cinder Pass to 20 in your example copy. Run the demo with that config and inspect `expected` in `recovered.status.json` for 10, 5, and 3 slots respectively.

```powershell
& ".\.venv\Scripts\station-monitor.exe" --config "examples/scenario.json" demo
& ".\.venv\Scripts\python.exe" -m pytest -q tests/test_integration.py
```

The integration tests exercise the packaged default schedule and a real loopback HTTP exchange. The custom demo exercises changes to your example config.

### Benchmark and find the slowest station

```powershell
$Benchmark = & ".\.venv\Scripts\station-monitor.exe" benchmark | Out-String | ConvertFrom-Json
$Benchmark.trials | Select-Object mode, workers, requests, peak_active_requests, elapsed_seconds
$Benchmark.trials[1].stations.PSObject.Properties |
    Sort-Object { $_.Value.elapsed_seconds } -Descending |
    Select-Object -First 1 @{Name='Station';Expression={$_.Name}},
        @{Name='Seconds';Expression={$_.Value.elapsed_seconds}},
        @{Name='Retries';Expression={$_.Value.retries}}
```

Per-station duration includes request time, commits, and retry waits after a worker starts the station. The benchmark uses separate databases and the same seeded feed for each trial. Timings are single observations of a simulated workload and vary by machine.

## Verification

```powershell
& ".\.venv\Scripts\python.exe" -m ruff format --check .
& ".\.venv\Scripts\python.exe" -m ruff check .
& ".\.venv\Scripts\python.exe" -m build --no-isolation
& ".\.venv\Scripts\python.exe" -m pytest -q
```

SQLite writes are synchronous and pages are small. The kit models a fixed reporting window, one collector run per database at a time, and published cursor stability across restarts. The demo injects a controlled task interruption. A separate test exits a child process inside a SQLite transaction to verify rollback after an abrupt stop. The benchmark uses an in-process transport, while the loopback test covers actual HTTP. Real weather data and production throughput are outside the scope of these results.
