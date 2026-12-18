"""Run a job's task graph for one partition, or for a whole date range in parallel."""
from __future__ import annotations

import datetime as dt
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Callable, Optional

from .dag import Task, TransientError, topological_order
from .ledger import Ledger


@dataclass
class Job:
    name: str
    tasks: list[Task]
    make_context: Callable[[str], dict]              # partition -> fresh context dict (open connections here)
    close_context: Callable[[dict], None] = lambda ctx: None
    rows_of: Callable[[dict], Optional[int]] = lambda ctx: ctx.get("rows_loaded")


@dataclass
class PartitionOutcome:
    partition: str
    status: str                                       # success | failed | skipped_done | skipped_busy
    task_retries: int = 0
    error: Optional[str] = None
    rows: Optional[int] = None


@dataclass
class BackfillSummary:
    outcomes: list[PartitionOutcome] = field(default_factory=list)

    def count(self, status: str) -> int:
        return sum(o.status == status for o in self.outcomes)

    @property
    def executed(self) -> int:
        return self.count("success") + self.count("failed")

    @property
    def task_retries(self) -> int:
        return sum(o.task_retries for o in self.outcomes)

    @property
    def failed(self) -> list[PartitionOutcome]:
        return [o for o in self.outcomes if o.status == "failed"]


def partitions(start: dt.date, end: dt.date) -> list[str]:
    return [(start + dt.timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]


def run_partition(job: Job, ledger: Ledger, partition: str, *, force: bool = False, lease_seconds: float = 900.0,
                  sleep: Callable[[float], None] = time.sleep, now: Optional[float] = None) -> PartitionOutcome:
    claim = ledger.claim(job.name, partition, lease_seconds, force, now)
    if claim == "done":
        return PartitionOutcome(partition, "skipped_done")
    if claim == "busy":
        return PartitionOutcome(partition, "skipped_busy")
    outcome = PartitionOutcome(partition, "success")
    ctx = job.make_context(partition)
    try:
        for task in topological_order(job.tasks):
            for attempt in range(task.retries + 1):
                try:
                    task.fn(ctx)
                    break
                except TransientError:
                    if attempt == task.retries:
                        raise
                    outcome.task_retries += 1
                    sleep(task.backoff_seconds * 2 ** attempt)
        outcome.rows = job.rows_of(ctx)
        ledger.finish(job.name, partition, True, outcome.rows)
    except Exception as exc:                          # noqa: BLE001 - the ledger must record every failure
        outcome.status, outcome.error = "failed", f"{type(exc).__name__}: {exc}"
        ledger.finish(job.name, partition, False, error=outcome.error)
    finally:
        job.close_context(ctx)
    return outcome


def backfill(job: Job, ledger: Ledger, start: dt.date, end: dt.date, *, max_workers: int = 4, force: bool = False,
             lease_seconds: float = 900.0, sleep: Callable[[float], None] = time.sleep) -> BackfillSummary:
    """Process every daily partition in [start, end]. One bad partition never stops the others."""
    parts = partitions(start, end)
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        outcomes = list(pool.map(lambda p: run_partition(job, ledger, p, force=force, lease_seconds=lease_seconds, sleep=sleep), parts))
    return BackfillSummary(outcomes)
