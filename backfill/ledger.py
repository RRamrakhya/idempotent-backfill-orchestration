"""Run ledger: one row per (job, partition) saying what happened. It is what makes reruns cheap and safe.

A partition is *claimed* atomically before work starts. A claim succeeds when the partition is pending, failed, or
stuck in 'running' for longer than the lease (the worker that held it presumably died). A partition that is already
'success' is never claimed unless ``force=True``; one that is 'running' under a live lease belongs to someone else.
"""
from __future__ import annotations

import sqlite3
import time
from typing import Optional


class Ledger:
    def __init__(self, path: str):
        self.path = path
        with self._conn() as c:
            c.executescript(
                """CREATE TABLE IF NOT EXISTS partition_runs (
                       job TEXT NOT NULL, partition TEXT NOT NULL, status TEXT NOT NULL,
                       attempts INTEGER NOT NULL DEFAULT 0, started_at REAL, finished_at REAL,
                       rows INTEGER, error TEXT, PRIMARY KEY (job, partition))"""
            )

    def _conn(self) -> sqlite3.Connection:
        c = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        c.execute("PRAGMA journal_mode=WAL")
        return c

    def claim(self, job: str, partition: str, lease_seconds: float, force: bool = False, now: Optional[float] = None) -> str:
        """Return 'claimed', 'done' (already succeeded) or 'busy' (another live worker has it)."""
        now = time.time() if now is None else now
        c = self._conn()
        try:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT status, started_at FROM partition_runs WHERE job=? AND partition=?", (job, partition)).fetchone()
            if row is None:
                c.execute("INSERT INTO partition_runs (job, partition, status, attempts, started_at) VALUES (?,?, 'running', 1, ?)",
                          (job, partition, now))
                result = "claimed"
            else:
                status, started = row
                if status == "success" and not force:
                    result = "done"
                elif status == "running" and not force and now - started < lease_seconds:
                    result = "busy"
                else:
                    c.execute("UPDATE partition_runs SET status='running', attempts=attempts+1, started_at=?, finished_at=NULL, error=NULL "
                              "WHERE job=? AND partition=?", (now, job, partition))
                    result = "claimed"
            c.execute("COMMIT")
            return result
        except Exception:
            c.execute("ROLLBACK")
            raise
        finally:
            c.close()

    def finish(self, job: str, partition: str, ok: bool, rows: Optional[int] = None, error: Optional[str] = None,
               now: Optional[float] = None) -> None:
        with self._conn() as c:
            c.execute("UPDATE partition_runs SET status=?, finished_at=?, rows=?, error=? WHERE job=? AND partition=?",
                      ("success" if ok else "failed", time.time() if now is None else now, rows, error, job, partition))

    def rows(self, job: str) -> dict[str, dict]:
        with self._conn() as c:
            cur = c.execute("SELECT partition, status, attempts, rows, error FROM partition_runs WHERE job=? ORDER BY partition", (job,))
            return {p: {"status": s, "attempts": a, "rows": r, "error": e} for p, s, a, r, e in cur}
