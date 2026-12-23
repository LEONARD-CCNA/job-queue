"""The command line."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import signal
import sys
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

from jobq.cron import Cron
from jobq.dashboard import describe, make_server
from jobq.queue import Queue
from jobq.worker import Worker


def _queue(path: str) -> Queue:
    if not os.path.exists(path):
        raise SystemExit(f"There's no {path} here. Say where the queue is with --db.")
    return Queue(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="jobq", description="Run and look after background jobs.")
    commands = parser.add_subparsers(dest="command", required=True)

    p = commands.add_parser("worker", help="do the jobs")
    p.add_argument("module", help="where the tasks are, like shop.jobs or shop.jobs:app")
    p.add_argument(
        "-n", "--processes", type=int, default=0, help="how many jobs at once (usually one for each processor)"
    )
    p.add_argument("-q", "--queue", action="append", help="only this queue; can be given more than once")
    p.add_argument("--until-empty", action="store_true", help="stop when nothing is left")

    for name, text in (
        ("list", "show jobs"),
        ("counts", "how many jobs are in each state"),
        ("retry", "give dead jobs a fresh start"),
        ("cancel", "cancel jobs"),
        ("dashboard", "show the queue on a page"),
    ):
        p = commands.add_parser(name, help=text)
        p.add_argument("--db", default="jobs.db", help="the queue's file (usually jobs.db)")
        if name == "list":
            p.add_argument("--state", choices=["waiting", "running", "done", "dead", "cancelled"])
            p.add_argument("--limit", type=int, default=20)
        if name in ("retry", "cancel"):
            p.add_argument("jobs", nargs="+", type=int)
        if name == "dashboard":
            p.add_argument("--port", type=int, default=8300)

    p = commands.add_parser("when", help="show the next times of a schedule")
    p.add_argument("cron")
    p.add_argument("--zone", default="Africa/Nairobi")
    a = parser.parse_args(argv)

    if a.command == "worker":
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%H:%M:%S", stream=sys.stderr)
        try:
            worker = Worker(a.module, processes=a.processes, queues=a.queue or ("default",))
        except (ImportError, AttributeError, ValueError) as e:
            raise SystemExit(f"Can't use {a.module}: {e}") from e
        for s in (signal.SIGINT, signal.SIGTERM):
            signal.signal(s, worker.stop)
        worker.run(until_empty=a.until_empty)
    elif a.command == "list":
        for j in _queue(a.db).list(a.state, a.limit):
            end = (
                f"  {j.error.strip().splitlines()[-1]}"
                if j.error
                else f"  gave {json.dumps(j.result)}"
                if j.result is not None
                else ""
            )
            print(
                f"{j.id:>6}  {j.state:<9} {j.tries}  {datetime.fromtimestamp(j.finished or j.run_at):%d %b %H:%M:%S}  {j.task}({describe(j.args)}){end}"
            )
    elif a.command == "counts":
        for state, n in _queue(a.db).counts().items():
            print(f"{state:<10}{n:>8}")
    elif a.command in ("retry", "cancel"):
        queue = _queue(a.db)
        bad = [n for n in a.jobs if not (queue.retry(n) if a.command == "retry" else queue.cancel(n))]
        if bad:
            print(
                f"Not possible for {', '.join(map(str, bad))}: only {'dead and cancelled jobs can be tried again' if a.command == 'retry' else 'unfinished jobs can be cancelled'}.",
                file=sys.stderr,
            )
            return 1
    elif a.command == "dashboard":
        server = make_server(_queue(a.db), a.port)
        print(f"The queue is at http://localhost:{server.server_address[1]}")
        with contextlib.suppress(KeyboardInterrupt):
            server.serve_forever()
    elif a.command == "when":
        try:
            cron, t = Cron(a.cron, a.zone), datetime.now(UTC)
        except (ValueError, KeyError) as e:
            raise SystemExit(str(e)) from e
        for _ in range(5):
            t = cron.after(t)
            print(f"{t.astimezone(ZoneInfo(a.zone)):%a %d %b %Y %H:%M %Z}")
    return 0
