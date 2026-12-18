import datetime as dt

import pytest

from backfill import CycleError, Ledger, Task, TransientError, backfill, run_partition, topological_order
from backfill.sales_job import Flakiness, connect, fingerprint, make_sales_job, seed_source

START = dt.date(2026, 3, 1)
NOOP = lambda s: None  # noqa: E731


@pytest.fixture()
def env(tmp_path):
    src, wh = str(tmp_path / "s.db"), str(tmp_path / "w.db")
    seed_source(src, START, 10, per_day=60, empty_days={"2026-03-04"}, bad_days={"2026-03-06"})
    return src, wh, Ledger(str(tmp_path / "l.db")), tmp_path


def test_topological_order_respects_dependencies():
    noop = lambda c: None  # noqa: E731
    order = [t.name for t in topological_order([Task("c", noop, ("b",)), Task("a", noop), Task("b", noop, ("a",))])]
    assert order == ["a", "b", "c"]


def test_cycles_and_unknown_dependencies_are_rejected():
    noop = lambda c: None  # noqa: E731
    with pytest.raises(CycleError, match="a -> b -> a"):
        topological_order([Task("a", noop, ("b",)), Task("b", noop, ("a",))])
    with pytest.raises(ValueError, match="unknown task"):
        topological_order([Task("a", noop, ("zzz",))])


def test_backfill_loads_good_days_and_isolates_the_bad_one(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    s = backfill(job, ledger, START, dt.date(2026, 3, 10), max_workers=3, sleep=NOOP)
    assert (s.count("success"), s.count("failed")) == (9, 1)
    assert s.failed[0].partition == "2026-03-06" and "DataQualityError" in s.failed[0].error
    assert ledger.rows(job.name)["2026-03-04"]["rows"] == 0                       # empty day: success, zero rows
    assert fingerprint(wh, "2026-03-06")[0] == 0                                  # nothing partial was loaded for the bad day


def test_transient_failures_are_retried_but_data_errors_are_not(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh, Flakiness({("extract", "2026-03-02"): 2}))
    o = run_partition(job, ledger, "2026-03-02", sleep=NOOP)
    assert o.status == "success" and o.task_retries == 2
    bad = run_partition(job, ledger, "2026-03-06", sleep=NOOP)
    assert bad.status == "failed" and bad.task_retries == 0


def test_retries_give_up_and_backoff_doubles(env):
    src, wh, ledger, _ = env
    sleeps = []
    job = make_sales_job(src, wh, Flakiness({("extract", "2026-03-02"): 99}))
    o = run_partition(job, ledger, "2026-03-02", sleep=sleeps.append)
    assert o.status == "failed" and "TransientError" in o.error and sleeps == [1.0, 2.0, 4.0]


def test_rerun_skips_successes_and_retries_only_failures(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    backfill(job, ledger, START, dt.date(2026, 3, 10), sleep=NOOP)
    s = backfill(job, ledger, START, dt.date(2026, 3, 10), sleep=NOOP)
    assert (s.count("skipped_done"), s.executed) == (9, 1)


def test_fixing_the_source_then_rerunning_completes_the_range(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    backfill(job, ledger, START, dt.date(2026, 3, 10), sleep=NOOP)
    connect(src).execute("UPDATE events SET unit_price = 20 WHERE unit_price < 0")
    s = backfill(job, ledger, START, dt.date(2026, 3, 10), sleep=NOOP)
    assert (s.count("success"), s.count("failed")) == (1, 0)
    assert fingerprint(wh, "2026-03-06")[0] > 0


def test_forced_rerun_is_idempotent(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    backfill(job, ledger, START, dt.date(2026, 3, 5), sleep=NOOP)
    snap = fingerprint(wh)
    backfill(job, ledger, START, dt.date(2026, 3, 5), force=True, sleep=NOOP)
    backfill(job, ledger, START, dt.date(2026, 3, 5), force=True, max_workers=5, sleep=NOOP)
    assert fingerprint(wh) == snap


def test_overwrite_reflects_corrected_source_and_leaves_other_days_alone(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    backfill(job, ledger, START, dt.date(2026, 3, 5), sleep=NOOP)
    other, day = fingerprint(wh, "2026-03-02"), fingerprint(wh, "2026-03-03")
    connect(src).execute("INSERT INTO events (ds, store_id, qty, unit_price) VALUES ('2026-03-03', 1, 1, 100.0)")
    run_partition(job, ledger, "2026-03-03", force=True, sleep=NOOP)
    assert fingerprint(wh, "2026-03-03")[1] == round(day[1] + 100.0, 2)
    assert fingerprint(wh, "2026-03-02") == other


def test_failed_load_does_not_leave_partial_partition(env):
    src, wh, ledger, _ = env
    job = make_sales_job(src, wh)
    run_partition(job, ledger, "2026-03-02", sleep=NOOP)
    good = fingerprint(wh, "2026-03-02")
    job_bad = make_sales_job(src, wh, Flakiness({("load", "2026-03-02"): 99}))
    o = run_partition(job_bad, ledger, "2026-03-02", force=True, sleep=NOOP)
    assert o.status == "failed"
    assert fingerprint(wh, "2026-03-02") == good                                   # previous good partition intact


def test_lease_semantics(tmp_path):
    led = Ledger(str(tmp_path / "l.db"))
    assert led.claim("j", "p", 900, now=0) == "claimed"
    assert led.claim("j", "p", 900, now=100) == "busy"
    assert led.claim("j", "p", 900, now=1000) == "claimed"                         # stale lease is taken over
    led.finish("j", "p", True, 5, now=1001)
    assert led.claim("j", "p", 900, now=2000) == "done"
    assert led.claim("j", "p", 900, force=True, now=2000) == "claimed"
    assert led.rows("j")["p"]["attempts"] == 3


def test_concurrent_claims_give_exactly_one_winner(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    led = Ledger(str(tmp_path / "l.db"))
    with ThreadPoolExecutor(8) as pool:
        results = list(pool.map(lambda _: led.claim("j", "p", 900), range(8)))
    assert results.count("claimed") == 1 and results.count("busy") == 7
