# Idempotent Backfills and Partitioned Job Orchestration

Run a daily job over a date range (a **backfill**) in parallel, retry transient failures, isolate bad days, rerun only what failed, and get *exactly the same result* no matter how many times you run it.

[![CI](https://github.com/RRamrakhya/idempotent-backfill-orchestration/actions/workflows/ci.yml/badge.svg)](https://github.com/RRamrakhya/idempotent-backfill-orchestration/actions/workflows/ci.yml)

**Author:** Kareena Ramrakhya · [github.com/RRamrakhya](https://github.com/RRamrakhya)

## The production problem

Everyone eventually has to reprocess history: a bug fix, a new column, a late upstream correction. Backfills go wrong in predictable ways:

* re-running a day **doubles its rows** because the job appends;
* one bad day **aborts** the other 29, or worse, is skipped without anyone noticing;
* a rerun re-does everything, including days that were already fine;
* two workers process the **same day** at once;
* a worker dies halfway and nobody knows whether the day is complete.

Workflow tools (Airflow, Dagster, Prefect) solve this with a handful of concepts. This repo implements those concepts in about 250 lines of plain Python so the mechanics are visible.

## Concepts implemented

| Concept | Where | What it guarantees |
|---|---|---|
| **Task DAG** with topological order and cycle detection | `backfill/dag.py` | tasks run after their dependencies; a circular definition fails at start-up with the cycle printed |
| **Idempotent partition overwrite** | `sales_job.load` | a day's rows are replaced (`DELETE` + `INSERT` in **one transaction**), so rerunning gives the same table |
| **Transient vs permanent errors** | `TransientError` | only transient failures are retried (exponential backoff); bad data fails fast and is recorded |
| **Run ledger** | `backfill/ledger.py` | one row per (job, partition): status, attempts, rows, error; the source of truth for "what ran" |
| **Skip what is done** | `Ledger.claim` | a successful partition is not run again unless you pass `force=True` |
| **Leases** | `Ledger.claim` | a partition marked `running` belongs to its worker; a stale lease (worker presumed dead) can be taken over |
| **Parallelism with isolation** | `backfill/runner.py` | a thread pool processes partitions concurrently; one failure never stops the others |
| **Post-load validation** | `validate` task | the warehouse revenue for the day must equal the source revenue, or the partition is marked failed |

The example job aggregates raw sales events into a per-store, per-day table: `extract → transform → load → validate`.

```
backfill(job, ledger, start, end, max_workers=4)
   ├─ 2026-03-01 ─ claim ▶ extract ▶ transform ▶ load ▶ validate ▶ ledger: success
   ├─ 2026-03-02 ─ ...
   └─ 2026-03-23 ─ claim ▶ extract ▶ transform ✗ DataQualityError ▶ ledger: failed (nothing was loaded for that day)
```

## Architecture

```mermaid
flowchart LR
  REQ["backfill(start, end)"] --> PART["one partition per day"]
  PART --> LEDGER{"Ledger<br/>already succeeded?"}
  LEDGER -->|"yes, skip"| DONE["done"]
  LEDGER -->|"no / failed"| JOB["run_partition()<br/>extract, validate, replace partition"]
  JOB -->|"delete + insert for that day, one transaction"| TGT[("Target table")]
  JOB -->|"success / failure recorded"| LEDGER
  JOB -->|"transient error: retry"| JOB
  DAG["dag.py<br/>tasks in topological order"] --> JOB
```

The diagram above is Mermaid, which GitHub renders directly. The same diagram is exported as an image at `docs/architecture.png` (source: `docs/architecture.mmd`).

![Architecture diagram](docs/architecture.png)

### How this maps to Azure, Snowflake, Databricks and SQL Server

| Piece in this repo | Azure / Databricks equivalent |
|---|---|
| One partition per day | ADF **tumbling window trigger**: one window per day, each with its own run, retries and dependency on the previous window; re-running a window is a first-class operation |
| Ledger of successes | The trigger-run history in ADF, or a control table in Azure SQL; Databricks Workflows keeps run history per task |
| `run_partition()` delete-then-insert for one day | A Delta `replaceWhere` write (or `INSERT OVERWRITE` by partition) in a Databricks notebook; in Snowflake a delete + insert in one transaction |
| `dag.py` task ordering | ADF activity dependencies, or Databricks Workflows task dependencies |
| Max parallel partitions | ADF `concurrency` on the trigger; Workflows `max_concurrent_runs` |

The key property is that re-running any day produces the same result, so a backfill after a bug fix is safe. Reference mapping only.

## Data

Fully **synthetic**: `backfill/sales_job.py` seeds a SQLite "source" with 30 days of random sales events (400 per day), one **empty day** and one day with **corrupt prices**, so the failure paths are exercised for real. SQLite in WAL mode stands in for the warehouse.

## Real output

Unedited output of `python -m backfill.demo` (also in `docs/demo_output.txt`):

```text
== 1. Backfill 30 days with 4 workers
     03-07: extract fails twice (transient)   03-19: load fails once   03-12: no source data   03-23: corrupt prices
  first run                          executed=30  success=29  failed=1  skipped(already done)= 0  task retries=3
  FAILED 2026-03-23: DataQualityError: 2026-03-23: event with qty=1, unit_price=-19.99 (store 3)
  partitions that needed retries: ['2026-03-07', '2026-03-19']
  empty day 03-12 recorded as: status=success rows=0
  warehouse: rows=224  revenue=1,540,308.24  units=33602

== 2. Run the same command again: only the failed partition is attempted
  second run                         executed= 1  success= 0  failed=1  skipped(already done)=29  task retries=0

== 3. Fix the bad source rows, run again
  third run                          executed= 1  success= 1  failed=0  skipped(already done)=29  task retries=0
  warehouse: rows=232  revenue=1,593,236.08  units=34827  (03-23 now included)

== 4. Idempotency: force-rerun the whole range, results must not change
  forced rerun of 30 partitions      executed=30  success=30  failed=0  skipped(already done)= 0  task retries=0
  warehouse fingerprint identical: True

== 5. Late data: 10 more events arrive for 03-05, rerun just that day
  03-05 revenue 57,210.87 -> 57,410.87  (+200.00 = 10 events x 2 x 10.0), other days untouched: True

== 6. A worker died mid-partition (stale lease) vs a worker that is still running
  worker A claims 03-01 at t=0              -> claimed
  worker B tries 03-01 at t=300 (lease 900) -> busy (A is presumably alive)
  worker B tries 03-01 at t=901             -> claimed (A is presumed dead; B takes over)
```

### Reading the output

* **First run**: 30 partitions, 29 succeed. Two days needed retries for simulated transient failures (extract failed twice on 03-07, load failed once on 03-19) and still succeeded. The empty day is a **success with zero rows**, which is recorded explicitly, not skipped. 03-23 fails on the corrupt price and loads nothing.
* **Second run**: the same command re-attempts only the one failed partition. The 29 successes are skipped.
* **Third run**, after the source is fixed: the one failed day completes and the warehouse totals change by exactly that day.
* **Forced rerun of all 30 days**: the warehouse fingerprint (row count, revenue, units) is **identical**. That is idempotency demonstrated, not claimed.
* **Late data**: 10 more events arrive for one day; re-running just that day adds exactly 10 × 2 × 10.0 = 200.00 and leaves every other day untouched.
* **Leases**: a second worker is refused while the first holds a live lease and may take over once the lease has expired.

## Design decisions and trade-offs

* **Overwrite by partition, not append.** The single most important rule for backfills. It also makes a retry after a half-finished attempt safe.
* **Ledger separate from data.** It can answer "what is failing?" without scanning tables. In production it is the orchestrator's metadata database.
* **Lease length is a trade-off.** Too short and a slow-but-alive worker gets duplicated (safe here, because the overwrite is idempotent, but wasteful); too long and a dead worker blocks its partition.
* **Threads, not processes.** The tasks are I/O-bound. For CPU-heavy work swap in `ProcessPoolExecutor`.

## Tests

`python -m pytest -q` runs 12 tests: topological order, cycle and unknown-dependency detection, good days load while the bad day is isolated, transient retries with exact backoff (1s, 2s, 4s), no retry for data errors, only failed partitions rerun, forced reruns are idempotent, corrected source data is reflected after a rerun, a failed load leaves the previous good partition intact, lease take-over semantics, and **exactly one winner** when eight threads claim the same partition.

## Limitations

* No scheduler, UI or alerting; this is the execution core, not a platform.
* Dependencies exist between tasks of one partition, not between partitions (for example "day N needs day N−1"). Add them as ledger preconditions if your logic needs it.

## Further reading (search by title)

* Airflow documentation: "Catchup and backfill".
* Maxime Beauchemin, "Functional Data Engineering: a modern paradigm for batch data processing".

## Run it yourself

Requires Python 3.12 or newer (CI uses 3.12). Everything runs locally and offline; no accounts, keys or downloads are needed.

```bash
git clone https://github.com/RRamrakhya/idempotent-backfill-orchestration.git
cd idempotent-backfill-orchestration
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                # 12 tests
python -m backfill.demo
```

## Project layout

```text
idempotent-backfill-orchestration/
├── .github/
│   └── workflows/
│       └── ci.yml
├── backfill/
│   ├── __init__.py
│   ├── dag.py
│   ├── demo.py
│   ├── ledger.py
│   ├── runner.py
│   └── sales_job.py
├── docs/
│   ├── architecture.mmd
│   ├── architecture.png
│   └── demo_output.txt
├── tests/
│   └── test_backfill.py
├── .gitignore
├── README.md
└── requirements.txt
```

A GitHub Actions workflow (`.github/workflows/ci.yml`) installs the pinned requirements, runs the tests and the demo on every push.

