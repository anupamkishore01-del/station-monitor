# Local verification evidence

Commands assume the project is installed as shown in the [README](../README.md). Run them from the repository root. The default input is seed 42, ten fictional stations, and a fixed 60-minute UTC window. All observation counts and timings below come from simulated fixtures.

## Correctness and recovery

| Claim and input | Reproduce | Expected behaviour | Observed result and output |
| --- | --- | --- | --- |
| Worker limit with eight stations and a three-worker gated HTTPX fixture | `python -m pytest -q tests/test_collector.py -k shared_pool` | At most three requests are active, and all eight finish. | The fixture and collector each reached a peak of three with eight total requests. Output is pytest console. |
| Restart with duplicate and overlapping pages, bad rows, and permanent transport faults | `station-monitor demo` | Interrupt at five commits, reopen the database, record permanent failures, recover, and match the clean reference. | Five committed pages before interruption, peak of four active requests on resume, two isolated failures before service recovery, 60 unique rows after recovery, three quarantined rows, and matching CSV bytes. See [demo summary](observed/demo.json) and [recovered station status](observed/recovered.status.json). The demo writes `artifacts/demo/demo-*/{interrupted,resumed,recovered,clean}.json` and `{recovered,clean}.csv`. |
| Records inserted before a checkpoint failure or abrupt process exit | `python -m pytest -q tests/test_store.py` | Rows and cursor roll back together. Replay commits once. Exact duplicates share one key and conflicting rows are quarantined. | The injected checkpoint failure rolled back accepted rows, quarantine, and cursor history. The process-stop test exited with code 91, reopened with zero rows and the original cursor, and replayed one row at the next checkpoint. All three tests passed. Output is pytest console and temporary SQLite files. |
| Retry budgets, Retry-After, cursor loops, cancellation | `python -m pytest -q tests/test_collector.py` | Respect retry hints and cap attempts or elapsed time. Detect a persisted cursor cycle. Close resources and preserve the last committed page on cancellation. | Fake-clock cases observed the one-second retry wait, refused a wait at the deadline, and stopped after the configured attempt limit. The shortened second request timeout stayed within the remaining budget. Loop and cancellation tests passed. Output is pytest console. |
| Real HTTP on `127.0.0.1` using an OS-selected port | `python -m pytest -q tests/test_integration.py -k real_http` | Serve, collect, export, and shut down the loopback listener. | Five requests returned 12 unique Alder Ridge observations. The temporary CSV contained a header and 12 data rows. The server exited with zero active requests. Output is pytest console and temporary CSV/status files. |
| Custom schedule sample with Alder Ridge at 6, Bracken Bay at 12, and Cinder Pass at 20 minutes | Copy the example config to `artifacts/custom scenario.json`, change the three `stations` entries, and run `station-monitor --config "artifacts/custom scenario.json" demo --output "artifacts/custom demo"`. | The 60-minute window has 10, 5, and 3 expected slots for those stations. | The observed counts were 10, 5, and 3 in `artifacts/custom demo/demo-*/recovered.status.json`. Both CSVs matched with 56 unique observations. |
| Packaged source and automated checks | `python -m ruff format --check .`, `python -m ruff check .`, `python -m build --no-isolation`, and `python -m pytest -q` | Formatting, lint, build, and tests succeed. | Ruff checked ten files, the build produced `dist/station_monitor-0.1.0.tar.gz` and `dist/station_monitor-0.1.0-py3-none-any.whl`, and the test suite reported **21 passed**. Output is the command console and `dist/`. |

For an interview, run the gated worker test and the restart demo. Point to the fixture and collector peaks in the first. In the second, use `recovered.csv` to inspect keys and `recovered.status.json` to explain why Heather Bank can complete its feed with a missing slot while Ironside Cliff initially fails with unresolved observations.

### What happens between an insert and its cursor update?

In [`Store.commit_page`](../src/station_monitor/store.py), `BEGIN IMMEDIATE` opens a SQLite transaction. The collector inserts accepted rows and quarantine records, then updates the checkpoint in that transaction. An abrupt stop between the inserts and the update leaves the whole page uncommitted. SQLite rolls back the interrupted transaction when the database reopens. `resume` fetches the same cursor and replays that page. If the commit already reached disk, the cursor and rows are both present, and collection starts from the next page. The primary key also handles duplicate or overlapping pages from the simulator. [The process-stop test](../tests/test_store.py) invokes `os._exit(91)` in a trigger just before the cursor update, then verifies the old checkpoint and a successful replay.

## Benchmark observation

Command executed with the default fixture: `station-monitor benchmark --output artifacts/benchmark-isolated`. Both trials used a fresh database, ten stations, the same seed and fault schedule, and HTTPX's in-process ASGI transport. The machine ran Windows 11 build 26300, Python 3.12.9, SQLite 3.45.3, and HTTPX 0.28.1.

| Trial | Workers | Requests | Simulator requests | Peak active requests | Elapsed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Serial | 1 | 26 | 26 | 1 | 2.500 s |
| Bounded | 4 | 26 | 26 | 4 | 1.204 s |

Elm Basin was the slowest station in the bounded trial at about 1.110 seconds with one retry. The fixture sets a one-second Retry-After header for its first request. The raw command output is written to `artifacts/benchmark-isolated/benchmark-*/benchmark.json`. See [recorded benchmark JSON](observed/benchmark.json). These are single local timing observations. The correctness tests assert request bounds and recovery independently of the benchmark.

## Python Developer Intern resume options

- Built an asyncio and HTTPX weather-feed collector with a shared client and bounded workers. Verified four concurrent requests at peak on a ten-station simulated workload.
- Implemented atomic SQLite checkpoints and idempotent writes. Recovered a run interrupted after five committed pages and reproduced the clean export byte for byte with 60 unique observations.
