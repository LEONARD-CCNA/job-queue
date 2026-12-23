# job-queue

`jobq` runs slow or unreliable work in the background: sending mail, calling another service, making reports. Your program puts a job in the queue and carries on. A worker does it, tries again when it fails, stops it when it takes too long, and runs things on a schedule.

It's plain Python with nothing to install beside it, and no server to run. The queue is one SQLite file.

```python
from jobq import Jobq

app = Jobq("jobs.db")


@app.task(tries=5, timeout=30)
def send_receipt(order: int, email: str) -> None: ...


@app.every("0 6 * * mon-fri", "Africa/Nairobi")
@app.task()
def morning_report() -> None: ...


send_receipt.send(1042, "achieng@example.com")
```

```console
$ jobq worker shop
21:14:03 worker started with 4 processes, for default
21:14:04 job 1 (send_receipt) done in 0.81 s
21:14:05 job 3 (send_receipt) try 1 of 4: ConnectionError: the mail server didn't answer; again in 2 s
21:14:06 job 23 (shrink_picture) try 1 of 2: took longer than 3 seconds; again in 4 s
```

![The dashboard, showing jobs that failed for good](docs/dashboard.png)

## Try it

You need Python 3.12 or newer.

```bash
pip install .
cd examples
python shop.py          # puts 23 jobs in the queue
jobq worker shop        # does them; some fail on purpose
jobq dashboard          # http://localhost:8300, for this computer only
```

## What it does

- **Tries again**, waiting twice as long each time, give or take a quarter so that a thousand failed jobs don't all come back in the same second. A job can also say when: `raise Retry(60)`. After its last try it's *dead* and kept with its error until you look.
- **Stops jobs that hang.** Each runs in a process of its own, which can be killed whatever it's doing.
- **Survives crashes.** If a job brings its process down, the worker starts a new one. If the whole worker dies, its jobs go to another worker after 30 seconds.
- **Schedules** in cron's language, in any time zone, right through clock changes. With several workers, each time still runs once. If nothing was running overnight, you get one report in the morning and not twelve.
- **Priorities, delays and separate queues**, and keys: `report.later(key="march")(3)` does nothing if that report is on its way already.
- **Checks arguments when you send**, not hours later in a worker's log.

| Command | |
| --- | --- |
| `jobq worker MODULE [-n 4] [-q mail] [--until-empty]` | do the jobs |
| `jobq list [--state dead]`, `jobq counts` | look |
| `jobq retry 17 18`, `jobq cancel 19` | mend |
| `jobq dashboard` | the same on a page |
| `jobq when "0 6 * * mon"` | the next times of a schedule |

## A job can run twice

Say a worker sends a mail and loses power before writing "done". Another worker will find the job unfinished and send the mail again. No queue can rule this out. Write jobs so that a second run does no harm: check first whether it's been done, or give the other side a number it can recognise.

What can't happen is that two workers *finish* the same job. When a worker takes a job it holds it for 30 seconds, and keeps extending that while it works. If it was frozen for longer and the job went to someone else, its answer is refused when it wakes up, because the job's try number has moved on.

## How it works

A worker is one parent and several child processes. The parent is the only one that talks to the queue: it takes jobs, hands them over through a pipe, watches the time and writes down the answers. The children only run your functions.

| File | |
| --- | --- |
| `queue.py` | the SQLite side; every change is one transaction |
| `worker.py` | parent and children, timeouts, stopping |
| `tasks.py` | decorators, and how long to wait |
| `cron.py` | schedules |
| `dashboard.py`, `cli.py` | looking and mending |

On SIGTERM or Ctrl+C a worker takes no new jobs, gives those at hand 20 seconds, and puts back what isn't finished.

## Limits

- One computer. SQLite files shouldn't be shared over a network. For several machines, use a queue on PostgreSQL or Redis.
- Each job costs a few writes to disk. That's fine for hundreds of jobs a second, not for tens of thousands.
- Arguments and results have to be JSON, and they're stored as plain text. Don't put passwords in them.
- Killing processes this way needs Linux or macOS. It hasn't been tried on Windows.

## Tests

```bash
pip install pytest ruff mypy
pytest
```

They kill workers and jobs for real, freeze one worker while another takes over its job, have four programs empty one queue together, and compare the schedules with a check of every minute in two weeks.

## Licence

MIT
