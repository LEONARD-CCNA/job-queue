"""The program that does the jobs."""

from __future__ import annotations

import importlib
import json
import logging
import multiprocessing as mp
import os
import signal
import socket
import sys
import threading
import time
import traceback
from collections.abc import Sequence
from dataclasses import dataclass
from multiprocessing.connection import Connection, wait
from typing import Any

from jobq.queue import Job
from jobq.tasks import Jobq, Retry, backoff

log = logging.getLogger("jobq")


def find(where: str) -> Jobq:
    """Finds the Jobq in a module: `shop.jobs`, or `shop.jobs:app` if there are several."""
    module_name, _, name = where.partition(":")
    if "" not in sys.path:
        sys.path.insert(0, "")
    module = importlib.import_module(module_name)
    if name:
        found = getattr(module, name)
        if isinstance(found, Jobq):
            return found
        raise ValueError(f"{where} isn't a Jobq")
    apps = [v for v in vars(module).values() if isinstance(v, Jobq)]
    if len(apps) != 1:
        raise ValueError(f"{module_name} has {len(apps)} Jobqs in it. Say which one, like {module_name}:app")
    return apps[0]


def _child(where: str, pipe: Connection) -> None:
    """Runs jobs one after another in a process of its own, so that one that hangs or crashes takes nothing else with it."""
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # Ctrl+C reaches every process, but only the parent decides what to do
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    app = find(where)
    while True:
        try:
            name, (args, kwargs) = pipe.recv()
        except EOFError:
            return
        answer: tuple[str, Any, float | None]
        try:
            result = app.tasks[name].function(*args, **kwargs)
            json.dumps(result)
            answer = ("done", result, None)
        except Retry as e:
            answer = ("retry", str(e), e.after)
        except BaseException as e:  # sys.exit() in a job ends the job, and not this process
            answer = ("failed", "".join(traceback.format_exception(e))[-8000:], None)
        pipe.send(answer)


@dataclass
class _Hand:
    """One child process, and what it's doing."""

    process: mp.process.BaseProcess
    pipe: Connection
    job: Job | None = None
    until: float = 0


class Worker:
    def __init__(
        self,
        where: str,
        *,
        processes: int = 0,
        queues: Sequence[str] = ("default",),
        lease: float = 30,
        poll: float = 0.5,
        grace: float = 20,
        keep: float = 7 * 86_400,
    ) -> None:
        self.where = where
        self.app = find(where)
        self.queue = self.app.queue
        self.name = f"{socket.gethostname()}:{os.getpid()}"
        self.count = processes or os.cpu_count() or 1
        self.queues, self.lease, self.poll, self.grace, self.keep = tuple(queues), lease, poll, grace, keep
        # A fresh start for each child. A forked copy could hold locks and database connections of ours.
        self._mp = mp.get_context("spawn")
        self._hands: list[_Hand] = []
        self._stopping = threading.Event()

    def stop(self, *_: object) -> None:
        """Takes no more jobs, and leaves `run` once the ones at hand are finished or `grace` seconds have passed."""
        self._stopping.set()

    def run(self, until_empty: bool = False) -> None:
        """Works until it's told to stop, or with `until_empty` until nothing is waiting or running."""
        log.info("%s started with %d processes, for %s", self.name, self.count, ", ".join(self.queues))
        self._hands = [self._hire() for _ in range(self.count)]
        chores = renewed = 0.0
        try:
            while not self._stopping.is_set():
                now = time.monotonic()
                if now >= chores:
                    self._chores()
                    chores = now + min(1.0, self.lease / 3)
                if now >= renewed:
                    self._renew()
                    renewed = now + self.lease / 3
                took = self._hand_out()
                self._collect(0 if took else self.poll)
                self._enforce()
                if until_empty and not took and not any(h.job for h in self._hands):
                    counts = self.queue.counts()
                    if not counts["waiting"] and not counts["running"]:
                        break
            self._wind_down()
        finally:
            for hand in self._hands:
                self._fire(hand)
            log.info("%s stopped", self.name)

    # ---- Children

    def _hire(self) -> _Hand:
        ours, theirs = self._mp.Pipe()
        process = self._mp.Process(target=_child, args=(self.where, theirs), daemon=True)
        process.start()
        theirs.close()  # so that we notice when the child's end closes
        return _Hand(process, ours)

    def _fire(self, hand: _Hand) -> None:
        hand.pipe.close()
        hand.process.terminate()
        hand.process.join(2)
        if hand.process.is_alive():
            hand.process.kill()
            hand.process.join()

    def _replace(self, hand: _Hand) -> None:
        self._fire(hand)
        self._hands[self._hands.index(hand)] = self._hire()

    # ---- The loop's parts

    def _chores(self) -> None:
        for job in self.queue.rescue(lambda task: self.app.tasks[task].tries if task in self.app.tasks else 1):
            log.warning("job %d (%s) was lost by %s", job.id, job.task, job.worker)
        for s in self.app.schedules:
            if s.queue in self.queues and self.queue.tick(
                s.name, f"{s.cron.text} {s.cron.zone}", s.next_after, s.task, s.args, queue=s.queue
            ):
                log.info("%s is due", s.name)
        self.queue.clean(self.keep)

    def _renew(self) -> None:
        for hand in self._hands:
            if hand.job and not self.queue.renew(hand.job, self.lease):
                log.warning(
                    "job %d (%s) was cancelled or given to someone else, so it's stopped here",
                    hand.job.id,
                    hand.job.task,
                )
                self._replace(hand)

    def _hand_out(self) -> bool:
        took = False
        for hand in list(self._hands):
            if hand.job:
                continue
            if not hand.process.is_alive():  # killed by someone while it was idle
                self._replace(hand)
                break
            job = self.queue.take(self.name, self.lease, self.queues)
            if job is None:
                break
            took = True
            task = self.app.tasks.get(job.task)
            if task is None:
                # Perhaps this worker is older than the program that sent it, so leave the job for a newer one.
                self.queue.failed(job, f"this worker has no task named {job.task}", 60 if job.tries < 5 else None)
                continue
            hand.job, hand.until = job, time.monotonic() + task.timeout
            try:
                hand.pipe.send((job.task, job.args))
            except OSError:
                self._lost(hand)
        return took

    def _collect(self, patience: float) -> None:
        """Waits for answers, or for a child to die."""
        busy = {h.pipe: h for h in self._hands if h.job}
        if not busy:
            self._stopping.wait(patience)
            return
        for pipe in wait(list(busy), patience):
            hand = busy[pipe]  # type: ignore[index]
            job = hand.job
            assert job
            try:
                kind, value, after = hand.pipe.recv()
            except (EOFError, OSError):
                self._lost(hand)
                continue
            hand.job = None
            took = time.time() - (job.started or 0)
            if kind == "done":
                if self.queue.done(job, value):
                    log.info("job %d (%s) done in %.2f s", job.id, job.task, took)
            else:
                self._try_again(job, value, after)

    def _lost(self, hand: _Hand) -> None:
        job, hand.job = hand.job, None
        hand.process.join(1)
        code = hand.process.exitcode
        self._replace(hand)
        if job:
            self._try_again(
                job,
                f"the process running this died ({signal.Signals(-code).name if code and code < 0 else f'exit code {code}'})",
                None,
            )

    def _enforce(self) -> None:
        """Stops jobs that take too long. A process can be killed whatever it's doing, which is why each has its own."""
        now = time.monotonic()
        for hand in list(self._hands):
            if hand.job and now >= hand.until and not hand.pipe.poll():
                job, hand.job = hand.job, None
                self._replace(hand)
                self._try_again(job, f"took longer than {self.app.tasks[job.task].timeout:g} seconds", None)

    def _try_again(self, job: Job, error: str, after: float | None) -> None:
        task = self.app.tasks[job.task]
        over = job.tries >= task.tries
        pause = None if over else after if after is not None else backoff(job.tries, task.first_wait)
        last = error.strip().splitlines()[-1] if error.strip() else "failed"
        if self.queue.failed(job, error, pause):
            log.warning(
                "job %d (%s) try %d of %d: %s; %s",
                job.id,
                job.task,
                job.tries,
                task.tries,
                last,
                "giving up" if pause is None else f"again in {pause:.0f} s",
            )

    def _wind_down(self) -> None:
        end = time.monotonic() + self.grace
        while any(h.job for h in self._hands) and time.monotonic() < end:
            self._renew()
            self._collect(min(0.5, max(0, end - time.monotonic())))
            self._enforce()
        for hand in self._hands:
            if hand.job:
                self.queue.give_back(hand.job)
                log.warning(
                    "job %d (%s) wasn't finished in time and went back in the queue", hand.job.id, hand.job.task
                )
                hand.job = None
