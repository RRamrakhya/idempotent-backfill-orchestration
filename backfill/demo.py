"""Run: python -m backfill.demo"""
from __future__ import annotations

import datetime as dt
import tempfile
from pathlib import Path

from .ledger import Ledger
from .runner import backfill
from .sales_job import Flakiness, connect, fingerprint, make_sales_job, seed_source

START, END = dt.date(2026, 3, 1), dt.date(2026, 3, 30)


def summarise(label, s) -> None:
    print(f"  {label:<34} executed={s.executed:>2}  success={s.count('success'):>2}  failed={s.count('failed')}  "
          f"skipped(already done)={s.count('skipped_done'):>2}  task retries={s.task_retries}")


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        src, wh, ledger_path = (str(Path(tmp, n)) for n in ("source.db", "warehouse.db", "ledger.db"))
        seed_source(src, START, 30, empty_days={"2026-03-12"}, bad_days={"2026-03-23"})
        ledger = Ledger(ledger_path)
        flaky = Flakiness({("extract", "2026-03-07"): 2, ("load", "2026-03-19"): 1})
        job = make_sales_job(src, wh, flaky)
        noop = lambda s: None  # noqa: E731  skip real sleeping in the demo

        print("== 1. Backfill 30 days with 4 workers")
        print("     03-07: extract fails twice (transient)   03-19: load fails once   03-12: no source data   03-23: corrupt prices")
        s = backfill(job, ledger, START, END, max_workers=4, sleep=noop)
        summarise("first run", s)
        for o in s.failed:
            print(f"  FAILED {o.partition}: {o.error}")
        print(f"  partitions that needed retries: {sorted(o.partition for o in s.outcomes if o.task_retries)}")
        rows = ledger.rows(job.name)
        print(f"  empty day 03-12 recorded as: status={rows['2026-03-12']['status']} rows={rows['2026-03-12']['rows']}")
        before = fingerprint(wh)
        print(f"  warehouse: rows={before[0]}  revenue={before[1]:,.2f}  units={before[2]}")

        print("\n== 2. Run the same command again: only the failed partition is attempted")
        s = backfill(job, ledger, START, END, sleep=noop)
        summarise("second run", s)

        print("\n== 3. Fix the bad source rows, run again")
        c = connect(src)
        c.execute("UPDATE events SET unit_price = 19.99 WHERE ds = '2026-03-23' AND unit_price < 0")
        c.close()
        s = backfill(job, ledger, START, END, sleep=noop)
        summarise("third run", s)
        after = fingerprint(wh)
        print(f"  warehouse: rows={after[0]}  revenue={after[1]:,.2f}  units={after[2]}  (03-23 now included)")

        print("\n== 4. Idempotency: force-rerun the whole range, results must not change")
        s = backfill(job, ledger, START, END, force=True, sleep=noop)
        summarise("forced rerun of 30 partitions", s)
        print(f"  warehouse fingerprint identical: {fingerprint(wh) == after}")

        print("\n== 5. Late data: 10 more events arrive for 03-05, rerun just that day")
        c = connect(src)
        c.executemany("INSERT INTO events (ds, store_id, qty, unit_price) VALUES ('2026-03-05', 1, 2, 10.0)", [()] * 10)
        c.close()
        old = fingerprint(wh, "2026-03-05")
        backfill(job, ledger, dt.date(2026, 3, 5), dt.date(2026, 3, 5), force=True, sleep=noop)
        new = fingerprint(wh, "2026-03-05")
        print(f"  03-05 revenue {old[1]:,.2f} -> {new[1]:,.2f}  (+{new[1] - old[1]:.2f} = 10 events x 2 x 10.0), other days untouched: "
              f"{fingerprint(wh)[1] == round(after[1] + 200, 2)}")

        print("\n== 6. A worker died mid-partition (stale lease) vs a worker that is still running")
        led = Ledger(str(Path(tmp, "ledger2.db")))
        print("  worker A claims 03-01 at t=0              ->", led.claim("j", "2026-03-01", 900, now=0))
        print("  worker B tries 03-01 at t=300 (lease 900) ->", led.claim("j", "2026-03-01", 900, now=300), "(A is presumably alive)")
        print("  worker B tries 03-01 at t=901             ->", led.claim("j", "2026-03-01", 900, now=901), "(A is presumed dead; B takes over)")


if __name__ == "__main__":
    main()
