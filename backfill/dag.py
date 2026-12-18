"""A tiny task graph: dependencies, topological order, cycle detection."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable


class TransientError(RuntimeError):
    """Raise for failures that a retry can fix (timeouts, lock contention, flaky upstream). Anything else is not retried."""


class CycleError(ValueError):
    pass


@dataclass
class Task:
    name: str
    fn: Callable[[dict], None]
    depends_on: tuple[str, ...] = ()
    retries: int = 3                      # extra attempts, only for TransientError
    backoff_seconds: float = 1.0


def topological_order(tasks: list[Task]) -> list[Task]:
    by_name = {t.name: t for t in tasks}
    if len(by_name) != len(tasks):
        raise ValueError("duplicate task names")
    for t in tasks:
        for d in t.depends_on:
            if d not in by_name:
                raise ValueError(f"task '{t.name}' depends on unknown task '{d}'")
    order: list[Task] = []
    state: dict[str, int] = {}            # 1 = visiting, 2 = done

    def visit(name: str, path: list[str]) -> None:
        if state.get(name) == 2:
            return
        if state.get(name) == 1:
            raise CycleError("cycle: " + " -> ".join(path + [name]))
        state[name] = 1
        for d in by_name[name].depends_on:
            visit(d, path + [name])
        state[name] = 2
        order.append(by_name[name])

    for t in tasks:
        visit(t.name, [])
    return order
