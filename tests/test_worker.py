import importlib
import json
import logging
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType

import pytest

from jobq.cli import main
from jobq.dashboard import make_server
from jobq.tasks import Jobq, backoff
from jobq.worker import Worker, find


@pytest.fixture
def sample(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[ModuleType]:
    monkeypatch.setenv("JOBQ_DIR", str(tmp_path))
    monkeypatch.syspath_prepend(str(Path(__file__).parent))
    monkeypatch.setenv("PYTHONPATH", str(Path(__file__).parent))
    sys.modules.pop("sample", None)
    yield importlib.import_module("sample")
    sys.modules.pop("sample", None)


def finish(**options: float) -> None:
    Worker("sample", processes=2, poll=0.05, **options).run(until_empty=True)  # type: ignore[arg-type]


def state(sample: ModuleType, number: int | None) -> tuple[str, int, object]:
    job = sample.app.queue.get(number)
    return job.state, job.tries, job.result if job.state == "done" else (job.error or "none").strip().splitlines()[-1]


def test_good_and_bad_jobs_side_by_side(sample: ModuleType, tmp_path: Path) -> None:
    sent = {
        "add": sample.add.send(2, b=3),
        "flaky": sample.flaky.send(3),
        "gives up": sample.flaky.later(priority=-1)(99),
        "crash": sample.crash.send(),
        "hang": sample.hang.send(),
        "busy": sample.busy.send(),
        "odd": sample.odd.send(),
        "leave": sample.leave.send(),
        "after": sample.add.later(priority=-5)(1),
    }
    start = time.monotonic()
    finish()
    assert time.monotonic() - start < 15
    assert state(sample, sent["add"]) == ("done", 1, 5)
    assert state(sample, sent["flaky"])[0] in ("done", "dead")  # it shares its counter with the next one
    assert state(sample, sent["gives up"])[:2] == ("dead", 3)
    assert state(sample, sent["crash"]) == ("dead", 2, "the process running this died (SIGKILL)")
    assert state(sample, sent["hang"]) == ("dead", 1, "took longer than 0.5 seconds")
    assert state(sample, sent["busy"]) == ("done", 2, "ok")
    assert "not JSON serializable" in str(state(sample, sent["odd"])[2])
    assert state(sample, sent["leave"])[2] == "SystemExit: 3"
    assert state(sample, sent["after"]) == ("done", 1, 2), "none of that hurt the jobs after it"
    assert len((tmp_path / "crash").read_text().splitlines()) == 2


def test_the_error_shows_where(sample: ModuleType) -> None:
    number = sample.flaky.send(99)
    finish()
    job = sample.app.queue.get(number)
    assert "sample.py" in job.error and "RuntimeError: try 3 failed" in job.error


def test_wrong_arguments_fail_when_sending(sample: ModuleType) -> None:
    with pytest.raises(TypeError):
        sample.add.send()
    with pytest.raises(TypeError):
        sample.add.send(1, c=2)
    with pytest.raises(TypeError):
        sample.add.send({1, 2})
    assert sample.add(1, 2) == 3, "calling it just calls it"
    assert sample.app.queue.counts()["waiting"] == 0


def test_a_task_nobody_knows_is_kept_for_later(sample: ModuleType) -> None:
    number = sample.app.queue.add("from_a_newer_program", [[], {}])
    worker = Worker("sample", processes=1, poll=0.05)
    threading.Timer(1.5, worker.stop).start()
    worker.run()
    assert state(sample, number)[:2] == ("waiting", 1)


def test_an_idle_process_that_dies_costs_nobody_a_try(sample: ModuleType) -> None:
    worker = Worker("sample", processes=1, poll=0.05)
    t = threading.Thread(target=worker.run, daemon=True)
    t.start()
    for n in range(5):
        while not worker._hands or worker._hands[0].job:
            time.sleep(0.02)
        hand = worker._hands[0]
        hand.process.kill()
        hand.process.join()
        number = sample.add.send(n)
        end = time.monotonic() + 10
        while state(sample, number)[0] != "done" and time.monotonic() < end:
            time.sleep(0.02)
        assert state(sample, number) == ("done", 1, n + 1)
    worker.stop()
    t.join(10)


def test_a_cancelled_job_is_stopped(sample: ModuleType, tmp_path: Path) -> None:
    number = sample.slow.send(30)
    worker = Worker("sample", processes=1, poll=0.05, lease=0.6)
    t = threading.Thread(target=worker.run, daemon=True)
    t.start()
    while not (tmp_path / "slow").exists():
        time.sleep(0.05)
    assert sample.app.queue.cancel(number)
    after = sample.add.send(1)
    end = time.monotonic() + 10
    while state(sample, after)[0] != "done" and time.monotonic() < end:
        time.sleep(0.05)
    worker.stop()
    t.join(10)
    assert state(sample, after)[0] == "done" and state(sample, number)[0] == "cancelled"
    assert not (tmp_path / "slow-end").exists()


def start(sample: ModuleType, tmp_path: Path) -> subprocess.Popen[bytes]:
    p = subprocess.Popen(
        [sys.executable, "-m", "jobq", "worker", "sample", "-n", "1"],
        stderr=(tmp_path / "log").open("ab"),
        env=os.environ,
    )
    end = time.monotonic() + 15
    while not (tmp_path / "slow").exists():
        assert time.monotonic() < end and p.poll() is None, (tmp_path / "log").read_text()
        time.sleep(0.05)
    return p


def test_a_polite_stop_lets_the_job_finish(sample: ModuleType, tmp_path: Path) -> None:
    number, next_one = sample.slow.send(1.5), sample.add.send(1)
    p = start(sample, tmp_path)
    p.send_signal(signal.SIGTERM)
    assert p.wait(15) == 0
    assert state(sample, number)[0] == "done" and state(sample, next_one)[0] == "waiting"


def test_a_killed_worker_loses_nothing(sample: ModuleType, tmp_path: Path) -> None:
    number = sample.slow.send(1)
    p = start(sample, tmp_path)
    p.kill()
    p.wait()
    assert state(sample, number)[0] == "running"
    sample.app.queue.clock = lambda: time.time() + 60  # rather than waiting out the lease
    assert len(sample.app.queue.rescue(lambda _: 5)) == 1
    sample.app.queue.clock = time.time
    with sample.app.queue._change() as db:
        db.execute("UPDATE jobs SET run_at = 0")
    finish()
    assert state(sample, number) == ("done", 2, "slept")


def test_waiting_longer_each_time() -> None:
    assert [backoff(n, 5, spread=lambda: 0.5) for n in (1, 2, 3, 4, 50)] == [5, 10, 20, 40, 3600]
    assert (backoff(1, 100, spread=lambda: 0), backoff(1, 100, spread=lambda: 1)) == (75, 125)


def test_setting_up_tasks(tmp_path: Path) -> None:
    app = Jobq(tmp_path / "x.db")

    @app.every("0 6 * * *", "Africa/Nairobi", "all")
    @app.every("0 18 * * *", "Africa/Nairobi", "some")
    @app.task()
    def report(which: str) -> None: ...

    assert [(s.name, s.args) for s in app.schedules] == [("report", [["some"], {}]), ("report-2", [["all"], {}])]
    with pytest.raises(ValueError, match="two tasks"):
        app.task(name="report")(print)
    with pytest.raises(ValueError):
        app.task(tries=0)
    with pytest.raises(TypeError):
        app.every("* * * * *")(report)
    for bad in ("os", "sample_that_is_missing"):
        with pytest.raises((ValueError, ImportError)):
            find(bad)


def test_the_command_line(
    sample: ModuleType, tmp_path: Path, capsys: pytest.CaptureFixture[str], caplog: pytest.LogCaptureFixture
) -> None:
    db = str(tmp_path / "jobs.db")
    number = sample.odd.send()
    sample.add.send(1, b=2)
    caplog.set_level(logging.CRITICAL)
    finish()
    assert main(["counts", "--db", db]) == 0
    assert "done             1" in capsys.readouterr().out
    main(["list", "--db", db])
    out = capsys.readouterr().out
    assert "add(1, 2)  gave 3" in out and "odd()  TypeError" in out
    assert main(["retry", "--db", db, str(number)]) == 0 and main(["retry", "--db", db, str(number)]) == 1
    assert main(["cancel", "--db", db, str(number)]) == 0
    main(["when", "0 6 * * mon"])
    assert capsys.readouterr().out.count("Mon") == 5
    for wrong in (["when", "nonsense"], ["counts", "--db", "missing.db"], ["worker", "not_there"]):
        with pytest.raises(SystemExit):
            main(wrong)


def test_the_dashboard(sample: ModuleType) -> None:
    number = sample.add.send(1)
    server = make_server(sample.app.queue, 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    base = f"http://localhost:{server.server_address[1]}"

    def ask(path: str, method: str = "GET", **headers: str) -> tuple[int, str]:
        request = urllib.request.Request(
            base + path, method=method, headers={k.replace("_", "-"): v for k, v in headers.items()}
        )
        try:
            with urllib.request.urlopen(request) as r:
                return r.status, r.read().decode()
        except urllib.error.HTTPError as e:
            return e.code, e.read().decode()

    assert "<title>jobq" in ask("/")[1]
    shown = json.loads(ask("/jobs")[1])
    assert shown["counts"]["waiting"] == 1 and shown["jobs"][0]["args"] == "1"
    assert ask(f"/cancel/{number}", "POST")[0] == 403, "what another site could send"
    assert ask("/jobs", Host="evil.example:8300")[0] == 403, "another name for this computer"
    assert ask(f"/cancel/{number}", "POST", X_Jobq="1")[0] == 200
    assert ask(f"/cancel/{number}", "POST", X_Jobq="1")[0] == 409
    assert ask("/cancel/x", "POST", X_Jobq="1")[0] == 404 and ask("/x")[0] == 404
    server.shutdown()
