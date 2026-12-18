"""Example job: aggregate raw sales events into a per-day, per-store table (extract -> transform -> load -> validate)."""
from __future__ import annotations

import datetime as dt
import random
import sqlite3
import threading
from typing import Optional

from .dag import Task, TransientError
from .runner import Job

SOURCE_DDL = """CREATE TABLE IF NOT EXISTS events (
    event_id INTEGER PRIMARY KEY, ds TEXT NOT NULL, store_id INTEGER NOT NULL, qty INTEGER NOT NULL, unit_price REAL NOT NULL);
CREATE INDEX IF NOT EXISTS ix_events_ds ON events(ds);"""
TARGET_DDL = """CREATE TABLE IF NOT EXISTS daily_store_sales (
    ds TEXT NOT NULL, store_id INTEGER NOT NULL, orders INTEGER NOT NULL, units INTEGER NOT NULL, revenue REAL NOT NULL,
    PRIMARY KEY (ds, store_id));"""


class DataQualityError(ValueError):
    """Bad source data. Retrying cannot fix it, so it is NOT a TransientError."""


def connect(path: str) -> sqlite3.Connection:
    c = sqlite3.connect(path, timeout=30, isolation_level=None)
    c.execute("PRAGMA journal_mode=WAL")
    return c


def seed_source(path: str, start: dt.date, days: int, per_day: int = 400, seed: int = 8, empty_days=(), bad_days=()) -> None:
    rng = random.Random(seed)
    c = connect(path)
    c.executescript(SOURCE_DDL)
    eid = 1
    rows = []
    for i in range(days):
        ds = (start + dt.timedelta(days=i)).isoformat()
        if ds in empty_days:
            continue
        for _ in range(per_day):
            price = round(rng.uniform(2, 90), 2)
            rows.append((eid, ds, rng.randrange(1, 9), rng.randrange(1, 6), price))
            eid += 1
        if ds in bad_days:
            rows.append((eid, ds, 3, 1, -19.99))
            eid += 1
    c.execute("BEGIN")
    c.executemany("INSERT INTO events VALUES (?,?,?,?,?)", rows)
    c.execute("COMMIT")
    c.close()


class Flakiness:
    """Make a task fail transiently N times for chosen partitions (simulates timeouts / lock contention)."""

    def __init__(self, plan: dict[tuple[str, str], int]):
        self.plan, self.lock = dict(plan), threading.Lock()

    def maybe_fail(self, task: str, partition: str) -> None:
        with self.lock:
            left = self.plan.get((task, partition), 0)
            if left > 0:
                self.plan[(task, partition)] = left - 1
                raise TransientError(f"simulated transient failure in {task} for {partition}")


def make_sales_job(source_path: str, warehouse_path: str, flaky: Optional[Flakiness] = None) -> Job:
    flaky = flaky or Flakiness({})
    connect(warehouse_path).executescript(TARGET_DDL)

    def make_ctx(ds: str) -> dict:
        return {"ds": ds, "src": connect(source_path), "wh": connect(warehouse_path)}

    def close_ctx(ctx: dict) -> None:
        ctx["src"].close()
        ctx["wh"].close()

    def extract(ctx):
        flaky.maybe_fail("extract", ctx["ds"])
        ctx["events"] = ctx["src"].execute("SELECT store_id, qty, unit_price FROM events WHERE ds = ?", (ctx["ds"],)).fetchall()

    def transform(ctx):
        agg: dict[int, list] = {}
        for store, qty, price in ctx["events"]:
            if price < 0 or qty <= 0:
                raise DataQualityError(f"{ctx['ds']}: event with qty={qty}, unit_price={price} (store {store})")
            a = agg.setdefault(store, [0, 0, 0.0])
            a[0] += 1
            a[1] += qty
            a[2] += qty * price
        ctx["agg"] = {s: (o, u, round(r, 2)) for s, (o, u, r) in agg.items()}

    def load(ctx):
        flaky.maybe_fail("load", ctx["ds"])
        wh = ctx["wh"]
        wh.execute("BEGIN")
        try:                                              # overwrite the partition: delete + insert in ONE transaction
            wh.execute("DELETE FROM daily_store_sales WHERE ds = ?", (ctx["ds"],))
            wh.executemany("INSERT INTO daily_store_sales VALUES (?,?,?,?,?)",
                           [(ctx["ds"], s, o, u, r) for s, (o, u, r) in ctx["agg"].items()])
            wh.execute("COMMIT")
        except Exception:
            wh.execute("ROLLBACK")
            raise
        ctx["rows_loaded"] = len(ctx["agg"])

    def validate(ctx):
        expected = round(sum(q * p for _, q, p in ctx["events"]), 2)
        got = ctx["wh"].execute("SELECT COALESCE(ROUND(SUM(revenue), 2), 0) FROM daily_store_sales WHERE ds = ?", (ctx["ds"],)).fetchone()[0]
        if abs(expected - got) > 0.05:
            raise DataQualityError(f"{ctx['ds']}: revenue in warehouse {got} != source {expected}")

    tasks = [Task("extract", extract), Task("transform", transform, ("extract",), retries=0),
             Task("load", load, ("transform",)), Task("validate", validate, ("load",), retries=0)]
    return Job("daily_store_sales", tasks, make_ctx, close_ctx)


def fingerprint(warehouse_path: str, ds: Optional[str] = None) -> tuple:
    c = connect(warehouse_path)
    q = "SELECT COUNT(*), ROUND(SUM(revenue), 2), SUM(units) FROM daily_store_sales" + (" WHERE ds = ?" if ds else "")
    out = c.execute(q, (ds,) if ds else ()).fetchone()
    c.close()
    return out
