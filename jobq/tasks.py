"""Turning functions into jobs."""

from __future__ import annotations

import inspect
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from jobq.cron import Cron
from jobq.queue import Queue


class Retry(Exception):
    """Raise this in a job to have it tried again after a time you choose, for instance when a service says to wait."""

    def __init__(self, after: float, why: str = "asked to be tried again") -> None:
        super().__init__(why)
        self.after = after


def backoff(tries: int, first: float, most: float = 3600, spread: Callable[[], float] = random.random) -> float:
    """
    How long to wait before the next try: twice as long each time, give or take a quarter.

    The spread matters when a service goes down with a thousand jobs waiting on it. Without it they'd all come back in
    the same second.
    """
    return float(min(most, first * 2 ** min(tries - 1, 30)) * (0.75 + spread() / 2))


@dataclass(frozen=True)
class Task[**P]:
    """A function that can be run later. Calling it still just calls it."""

    name: str
    function: Callable[P, Any]
    app: Jobq
    tries: int
    timeout: float
    first_wait: float
    queue: str
    priority: int

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> Any:
        return self.function(*args, **kwargs)

    def _args(self, args: tuple[Any, ...], kwargs: dict[str, Any]) -> list[Any]:
        """Checks the arguments now, when whoever got them wrong is still looking, and not later in a worker's log."""
        bound = inspect.signature(self.function).bind(*args, **kwargs)
        return [list(bound.args), bound.kwargs]

    def send(self, *args: P.args, **kwargs: P.kwargs) -> int | None:
        """Puts the job in the queue, to run as soon as a worker is free."""
        return self.app.queue.add(self.name, self._args(args, kwargs), queue=self.queue, priority=self.priority)

    def later(
        self, delay: float = 0, *, key: str | None = None, priority: int | None = None, run_at: datetime | None = None
    ) -> Callable[P, int | None]:
        """
        For sending with options: `report.later(60, key="report-7")(7)` runs in a minute, unless a job with that key is
        waiting already.
        """

        def send(*args: P.args, **kwargs: P.kwargs) -> int | None:
            return self.app.queue.add(
                self.name,
                self._args(args, kwargs),
                queue=self.queue,
                priority=self.priority if priority is None else priority,
                delay=delay,
                run_at=run_at.timestamp() if run_at else None,
                key=key,
            )

        return send


@dataclass(frozen=True)
class Schedule:
    name: str
    cron: Cron
    task: str
    args: list[Any]
    queue: str

    def next_after(self, moment: float) -> float:
        return self.cron.after(datetime.fromtimestamp(moment, UTC)).timestamp()


class Jobq:
    """Holds the queue and every task that a program knows."""

    def __init__(self, path: str | Path = "jobs.db", queue: Queue | None = None) -> None:
        self.queue = queue or Queue(path)
        self.tasks: dict[str, Task[...]] = {}
        self.schedules: list[Schedule] = []

    def task[**P](
        self,
        *,
        tries: int = 5,
        timeout: float = 300,
        first_wait: float = 5,
        queue: str = "default",
        priority: int = 0,
        name: str | None = None,
    ) -> Callable[[Callable[P, Any]], Task[P]]:
        """Makes a function into a task. It gets that many tries, and each has to finish within `timeout` seconds."""
        if tries < 1 or timeout <= 0:
            raise ValueError("a task needs at least one try, and some time")

        def wrap(function: Callable[P, Any]) -> Task[P]:
            task = Task(name or function.__name__, function, self, tries, timeout, first_wait, queue, priority)
            if task.name in self.tasks:
                raise ValueError(f"there are two tasks named {task.name}")
            self.tasks[task.name] = task
            return task

        return wrap

    def every(self, cron: str, zone: str = "UTC", *args: Any, **kwargs: Any) -> Callable[[Task[...]], Task[...]]:
        """Also runs a task on a schedule: `@app.every("0 6 * * mon-fri", "Africa/Nairobi")`."""

        def wrap(task: Task[...]) -> Task[...]:
            same = sum(s.task == task.name for s in self.schedules)
            self.schedules.append(
                Schedule(
                    task.name + (f"-{same + 1}" if same else ""),
                    Cron(cron, zone),
                    task.name,
                    task._args(args, kwargs),
                    task.queue,
                )
            )
            return task

        return wrap
