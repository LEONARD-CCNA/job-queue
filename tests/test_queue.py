import multiprocessing as mp
from pathlib import Path

import pytest

from jobq import Queue


class Clock:
    now = 1_800_000_000.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def queue(tmp_path: Path, clock: Clock) -> Queue:
    return Queue(tmp_path / "jobs.db", clock)


def order(queue: Queue) -> list[str]:
    out = []
    while job := queue.take("w", 30):
        out.append(job.task)
    return out


def test_first_the_important_then_the_oldest(queue: Queue, clock: Clock) -> None:
    queue.add("a")
    clock.now += 1
    queue.add("b")
    queue.add("urgent", priority=5)
    queue.add("someday", priority=-1)
    queue.add("later", delay=60)
    queue.add("other", queue="mail")
    assert order(queue) == ["urgent", "a", "b", "someday"]
    clock.now += 60
    assert order(queue) == ["later"]
    job = queue.take("w", 30, ["default", "mail"])
    assert job and job.task == "other"


def test_a_job_from_start_to_end(queue: Queue, clock: Clock) -> None:
    number = queue.add("sum", [1, "two", {"three": None}])
    assert number is not None
    job = queue.take("w", 30)
    assert job and (job.args, job.tries, job.state) == ([1, "two", {"three": None}], 1, "running")
    assert queue.take("w2", 30) is None
    clock.now += 2
    assert queue.done(job, {"x": 1})
    end = queue.get(number)
    assert end and (end.state, end.result, end.finished) == ("done", {"x": 1}, clock.now)
    assert not queue.done(job), "only once"


def test_failing_and_trying_again(queue: Queue, clock: Clock) -> None:
    number = queue.add("x") or 0
    job = queue.take("w", 30)
    assert job and queue.failed(job, "oh no", 10)
    assert queue.take("w", 30) is None
    clock.now += 10
    job = queue.take("w", 30)
    assert job and job.tries == 2 and queue.failed(job, "oh no", None)
    dead = queue.get(number)
    assert dead and (dead.state, dead.error) == ("dead", "oh no")
    assert queue.retry(number) and not queue.retry(number)
    job = queue.take("w", 30)
    assert job and job.tries == 1


def test_a_silent_worker_loses_its_job(queue: Queue, clock: Clock) -> None:
    queue.add("x")
    slow = queue.take("slow", 30)
    assert slow
    clock.now += 25
    assert queue.renew(slow, 30)
    clock.now += 25
    assert queue.rescue(lambda _: 3) == []
    clock.now += 10
    assert [j.id for j in queue.rescue(lambda _: 3)] == [slow.id]
    fast = queue.take("fast", 30)
    assert fast and fast.tries == 2
    # The slow one wakes up. Whatever it says now must not count.
    assert (
        not queue.renew(slow, 30)
        and not queue.done(slow, "stale")
        and not queue.failed(slow, "stale", 1)
        and not queue.give_back(slow)
    )
    assert queue.done(fast, "good")
    end = queue.get(fast.id)
    assert end and end.result == "good"


def test_the_same_worker_twice_is_told_apart_too(queue: Queue, clock: Clock) -> None:
    queue.add("x")
    first = queue.take("w", 30)
    clock.now += 31
    queue.rescue(lambda _: 3)
    second = queue.take("w", 30)
    assert first and second and not queue.done(first) and queue.done(second)


def test_a_job_that_kills_its_workers_ends_up_dead(queue: Queue, clock: Clock) -> None:
    number = queue.add("poison") or 0
    for _ in range(3):
        assert queue.take("w", 30)
        clock.now += 31
        queue.rescue(lambda _: 3)
    end = queue.get(number)
    assert end and end.state == "dead" and "disappeared" in (end.error or "")


def test_one_unfinished_job_per_key(queue: Queue) -> None:
    number = queue.add("report", key="march") or 0
    assert queue.add("report", key="march") is None
    job = queue.take("w", 30)
    assert job and queue.add("report", key="march") is None, "running counts too"
    queue.failed(job, "x", None)
    assert queue.add("report", key="march")
    assert not queue.retry(number), "a new one took its place"


def test_cancelling(queue: Queue) -> None:
    waiting, running = queue.add("a") or 0, queue.add("b", priority=1) or 0
    job = queue.take("w", 30)
    assert job and job.id == running
    assert queue.cancel(waiting) and queue.cancel(running) and not queue.cancel(running)
    assert not queue.renew(job, 30), "its worker finds out"
    assert queue.counts() == {"waiting": 0, "running": 0, "done": 0, "dead": 0, "cancelled": 2}


def test_giving_back_does_not_cost_a_try(queue: Queue) -> None:
    queue.add("a")
    for _ in range(5):
        job = queue.take("w", 30)
        assert job and job.tries == 1 and queue.give_back(job)


def test_schedules_fire_once_for_everyone(queue: Queue, clock: Clock) -> None:
    every = lambda t: t // 60 * 60 + 60  # noqa: E731
    tick = lambda cron="* * * * *": queue.tick("clean", cron, every, "clean")  # noqa: E731
    assert not tick(), "the first look only writes down when"
    clock.now += 60
    assert tick() and not tick()
    clock.now += 60
    assert not tick(), "the last one hasn't been done yet"
    job = queue.take("w", 30)
    assert job and queue.done(job)
    clock.now += 3600
    assert tick() and not tick(), "an hour of missed ones is one job"
    clock.now += 60
    assert not tick("0 * * * *"), "a changed schedule starts afresh"


def test_old_jobs_are_forgotten_but_not_dead_ones(queue: Queue, clock: Clock) -> None:
    for end in ("done", "dead"):
        queue.add(end)
        job = queue.take("w", 30)
        assert job
        queue.done(job) if end == "done" else queue.failed(job, "x", None)
    clock.now += 100
    assert queue.clean(200) == 0 and queue.clean(50) == 1
    assert queue.counts()["dead"] == 1


def _take_all(path: str, out: "mp.Queue[list[int]]") -> None:
    queue, mine = Queue(path), []
    while job := queue.take(str(mp.current_process().pid), 30):
        mine.append(job.id)
        assert queue.done(job)
    out.put(mine)


def test_several_programs_never_take_the_same_job(tmp_path: Path) -> None:
    path = str(tmp_path / "jobs.db")
    queue = Queue(path)
    numbers = [queue.add("x") for _ in range(400)]
    context = mp.get_context("spawn")
    out = context.Queue()
    programs = [context.Process(target=_take_all, args=(path, out)) for _ in range(4)]
    for p in programs:
        p.start()
    taken = [out.get(timeout=30) for _ in programs]
    for p in programs:
        p.join()
    assert sorted(n for t in taken for n in t) == numbers


def test_another_version_is_left_alone(tmp_path: Path) -> None:
    import sqlite3

    db = sqlite3.connect(tmp_path / "x.db")
    db.execute("PRAGMA user_version = 9")
    db.close()
    with pytest.raises(RuntimeError, match="another version"):
        Queue(tmp_path / "x.db")
