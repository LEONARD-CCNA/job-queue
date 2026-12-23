"""Tasks for the worker's tests. JOBQ_DIR says where the queue is and where they leave their marks."""

import os
import signal
import time
from pathlib import Path

from jobq import Jobq, Retry

home = Path(os.environ.get("JOBQ_DIR", "."))
app = Jobq(home / "jobs.db")


def mark(name: str) -> int:
    with open(home / name, "a") as f:
        f.write(f"{os.getpid()}\n")
    return len((home / name).read_text().splitlines())


@app.task()
def add(a: int, b: int = 1) -> int:
    return a + b


@app.task(tries=3, first_wait=0.05)
def flaky(good_on: int) -> int:
    n = mark("flaky")
    if n < good_on:
        raise RuntimeError(f"try {n} failed")
    return n


@app.task(tries=2, first_wait=0.05)
def crash() -> None:
    mark("crash")
    os.kill(os.getpid(), signal.SIGKILL)


@app.task(tries=1, timeout=0.5)
def hang() -> None:
    mark("hang")
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while True:
        time.sleep(1)


@app.task(tries=2)
def busy() -> str:
    if mark("busy") == 1:
        raise Retry(0.1, "come back later")
    return "ok"


@app.task()
def slow(seconds: float) -> str:
    mark("slow")
    time.sleep(seconds)
    mark("slow-end")
    return "slept"


@app.task(tries=1)
def odd() -> object:
    return object()


@app.task(tries=1)
def leave() -> None:
    raise SystemExit(3)
