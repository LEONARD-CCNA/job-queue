"""The queue itself: jobs in an SQLite file, shared by any number of programs on one computer."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

SCHEMA = """
CREATE TABLE jobs (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    task     TEXT NOT NULL,
    args     TEXT NOT NULL,
    queue    TEXT NOT NULL,
    priority INTEGER NOT NULL,
    state    TEXT NOT NULL CHECK (state IN ('waiting', 'running', 'done', 'dead', 'cancelled')),
    run_at   REAL NOT NULL,
    tries    INTEGER NOT NULL DEFAULT 0,
    lease    REAL,              -- while running: when it counts as lost
    worker   TEXT,
    key      TEXT,              -- only one unfinished job may have it
    created  REAL NOT NULL,
    started  REAL,
    finished REAL,
    result   TEXT,
    error    TEXT
) STRICT;
CREATE INDEX jobs_next ON jobs (queue, priority DESC, run_at, id) WHERE state = 'waiting';
CREATE INDEX jobs_running ON jobs (lease) WHERE state = 'running';
CREATE INDEX jobs_finished ON jobs (finished) WHERE state IN ('done', 'cancelled');
CREATE UNIQUE INDEX one_unfinished_per_key ON jobs (key) WHERE state IN ('waiting', 'running');
-- When each schedule last put a job in the queue, so that several workers don't do it twice.
CREATE TABLE schedules (name TEXT PRIMARY KEY, next REAL NOT NULL, cron TEXT NOT NULL) STRICT;
PRAGMA user_version = 1;
"""


@dataclass(frozen=True)
class Job:
    id: int
    task: str
    args: list[Any]
    queue: str
    priority: int
    state: str
    run_at: float
    tries: int
    worker: str | None
    key: str | None
    created: float
    started: float | None
    finished: float | None
    result: Any
    error: str | None


class Queue:
    """
    Every change is one transaction, so programs can be killed at any moment without leaving a job half moved.

    A job that a worker takes is *leased*: the worker keeps saying that it's still at it. If it falls silent, the job
    goes to another worker. That means a job can run twice, when a worker finishes the work and dies before writing that
    down. No queue can avoid that, so jobs should be written so that running twice does no harm.
    """

    def __init__(self, path: str | Path, clock: Callable[[], float] = time.time) -> None:
        self.path = str(path)
        self.clock = clock
        self._local = threading.local()
        with self._change() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                for statement in SCHEMA.split(";\n"):
                    db.execute(statement)
            elif version != 1:
                raise RuntimeError(f"{path} was made by another version of jobq")

    @property
    def _db(self) -> sqlite3.Connection:
        """One connection per thread: SQLite's connections aren't made for sharing."""
        db: sqlite3.Connection | None = getattr(self._local, "db", None)
        if db is None:
            db = sqlite3.connect(self.path, timeout=30, isolation_level=None)
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode = WAL")
            db.execute("PRAGMA synchronous = NORMAL")
            self._local.db = db
        return db

    def close(self) -> None:
        db: sqlite3.Connection | None = getattr(self._local, "db", None)
        if db is not None:
            db.close()
            self._local.db = None

    @contextmanager
    def _change(self) -> Iterator[sqlite3.Connection]:
        db = self._db
        db.execute("BEGIN IMMEDIATE")  # wait for our turn now, not half way through
        try:
            yield db
        except BaseException:
            db.execute("ROLLBACK")
            raise
        db.execute("COMMIT")

    @staticmethod
    def _job(row: sqlite3.Row) -> Job:
        d = dict(row)
        del d["lease"]
        return Job(
            **{**d, "args": json.loads(d["args"]), "result": None if d["result"] is None else json.loads(d["result"])}
        )

    # ---- Putting jobs in

    def add(
        self,
        task: str,
        args: Sequence[Any] = (),
        *,
        queue: str = "default",
        priority: int = 0,
        delay: float = 0,
        run_at: float | None = None,
        key: str | None = None,
    ) -> int | None:
        """Adds a job and gives its number, or None if an unfinished job with the same key is there already."""
        with self._change() as db:
            return self._add(
                db, task, args, queue, priority, run_at if run_at is not None else self.clock() + delay, key
            )

    def _add(
        self,
        db: sqlite3.Connection,
        task: str,
        args: Sequence[Any],
        queue: str,
        priority: int,
        run_at: float,
        key: str | None,
    ) -> int | None:
        row = db.execute(
            "INSERT INTO jobs (task, args, queue, priority, state, run_at, key, created) VALUES (?, ?, ?, ?, 'waiting', ?, ?, ?) "
            "ON CONFLICT DO NOTHING RETURNING id",
            (task, json.dumps(list(args), allow_nan=False), queue, priority, run_at, key, self.clock()),
        ).fetchall()
        return int(row[0]["id"]) if row else None

    def tick(
        self,
        name: str,
        cron: str,
        next_after: Callable[[float], float],
        task: str,
        args: Sequence[Any] = (),
        *,
        queue: str = "default",
    ) -> bool:
        """
        Adds a scheduled job if its time has come. Whichever worker asks first does it, for all of them.

        If nothing was running for a while, the missed times become one job and not a flood.
        """
        now = self.clock()
        with self._change() as db:
            row = db.execute("SELECT next, cron FROM schedules WHERE name = ?", (name,)).fetchone()
            due = row is not None and row["cron"] == cron and row["next"] <= now
            if row is None or row["cron"] != cron or due:
                db.execute(
                    "INSERT INTO schedules VALUES (?, ?, ?) ON CONFLICT DO UPDATE SET next = excluded.next, cron = excluded.cron",
                    (name, next_after(now), cron),
                )
            # If the last one is still waiting or running, a second one beside it wouldn't help.
            return due and self._add(db, task, args, queue, 0, now, f"schedule:{name}") is not None

    # ---- Taking them out

    def take(self, worker: str, lease: float, queues: Iterable[str] = ("default",)) -> Job | None:
        """Takes the next job: the highest priority first, and among equals the one that has been due longest."""
        now = self.clock()
        names = list(queues)
        with self._change() as db:
            row = db.execute(
                f"""UPDATE jobs SET state = 'running', worker = ?, lease = ?, started = ?, tries = tries + 1, error = NULL
                    WHERE id = (SELECT id FROM jobs WHERE state = 'waiting' AND queue IN ({", ".join("?" * len(names))}) AND run_at <= ?
                                ORDER BY priority DESC, run_at, id LIMIT 1) RETURNING *""",
                (worker, now + lease, now, *names, now),
            ).fetchall()
        return self._job(row[0]) if row else None

    def _finish(self, job: Job, sets: str, values: tuple[Any, ...]) -> bool:
        """
        Moves a job on, but only if it's still ours. If we were silent for too long it may have been given to someone
        else, and then `tries` has gone up and our answer comes too late.
        """
        with self._change() as db:
            return (
                db.execute(
                    f"UPDATE jobs SET lease = NULL, worker = NULL, {sets} WHERE id = ? AND state = 'running' AND worker = ? AND tries = ?",
                    (*values, job.id, job.worker, job.tries),
                ).rowcount
                == 1
            )

    def renew(self, job: Job, lease: float) -> bool:
        """Says that a job is still being worked on. False means it's no longer ours, and the work should stop."""
        with self._change() as db:
            return (
                db.execute(
                    "UPDATE jobs SET lease = ? WHERE id = ? AND state = 'running' AND worker = ? AND tries = ?",
                    (self.clock() + lease, job.id, job.worker, job.tries),
                ).rowcount
                == 1
            )

    def done(self, job: Job, result: Any = None) -> bool:
        return self._finish(job, "state = 'done', finished = ?, result = ?", (self.clock(), json.dumps(result)))

    def failed(self, job: Job, error: str, retry_in: float | None) -> bool:
        """Puts a failed job back to be tried again, or lays it aside as dead if `retry_in` is None."""
        if retry_in is None:
            return self._finish(job, "state = 'dead', finished = ?, error = ?", (self.clock(), error))
        return self._finish(job, "state = 'waiting', run_at = ?, error = ?", (self.clock() + retry_in, error))

    def give_back(self, job: Job) -> bool:
        """Puts a job back as if it had never been taken, for a worker that has to stop."""
        return self._finish(job, "state = 'waiting', started = NULL, tries = tries - 1", ())

    def rescue(self, max_tries: Callable[[str], int]) -> list[Job]:
        """Finds jobs whose worker has gone silent. They go back in the queue, unless they've used up their tries."""
        now = self.clock()
        with self._change() as db:
            rows = [
                self._job(r)
                for r in db.execute("SELECT * FROM jobs WHERE state = 'running' AND lease < ?", (now,)).fetchall()
            ]
            for job in rows:
                # A job that kills whoever runs it must not go round for ever.
                over = job.tries >= max_tries(job.task)
                db.execute(
                    "UPDATE jobs SET state = ?, lease = NULL, worker = NULL, run_at = ?, finished = ?, error = ? WHERE id = ?",
                    (
                        "dead" if over else "waiting",
                        now,
                        now if over else None,
                        f"{job.worker} disappeared while running this",
                        job.id,
                    ),
                )
        return rows

    # ---- Looking and mending

    def get(self, job: int) -> Job | None:
        row = self._db.execute("SELECT * FROM jobs WHERE id = ?", (job,)).fetchone()
        return self._job(row) if row else None

    def list(self, state: str | None = None, limit: int = 50, task: str | None = None) -> list[Job]:
        rows = self._db.execute(
            "SELECT * FROM jobs WHERE (?1 IS NULL OR state = ?1) AND (?2 IS NULL OR task = ?2) ORDER BY id DESC LIMIT ?3",
            (state, task, limit),
        ).fetchall()
        return [self._job(r) for r in rows]

    def counts(self) -> dict[str, int]:
        found = dict.fromkeys(("waiting", "running", "done", "dead", "cancelled"), 0)
        found.update(
            {r["state"]: r["n"] for r in self._db.execute("SELECT state, count(*) AS n FROM jobs GROUP BY state")}
        )
        return found

    def retry(self, job: int) -> bool:
        """Gives a dead or cancelled job a fresh start."""
        with self._change() as db:
            try:
                return (
                    db.execute(
                        "UPDATE jobs SET state = 'waiting', tries = 0, run_at = ?, finished = NULL, started = NULL WHERE id = ? AND state IN ('dead', 'cancelled')",
                        (self.clock(), job),
                    ).rowcount
                    == 1
                )
            except sqlite3.IntegrityError:
                return False  # another job with its key is on the way

    def cancel(self, job: int) -> bool:
        """Cancels a job that's waiting, or one that's running: its worker notices when it next renews."""
        with self._change() as db:
            return (
                db.execute(
                    "UPDATE jobs SET state = 'cancelled', lease = NULL, worker = NULL, finished = ? WHERE id = ? AND state IN ('waiting', 'running')",
                    (self.clock(), job),
                ).rowcount
                == 1
            )

    def clean(self, older_than: float) -> int:
        """Forgets jobs that finished well. Dead ones stay until someone has looked at them."""
        with self._change() as db:
            return db.execute(
                "DELETE FROM jobs WHERE state IN ('done', 'cancelled') AND finished < ?", (self.clock() - older_than,)
            ).rowcount

    def next_run(self) -> float | None:
        """When the earliest waiting job is due."""
        found: float | None = self._db.execute("SELECT min(run_at) FROM jobs WHERE state = 'waiting'").fetchone()[0]
        return found
