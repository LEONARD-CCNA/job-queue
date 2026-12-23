from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from jobq import Cron


def after(cron: str, moment: str, zone: str = "UTC") -> str:
    z = ZoneInfo(zone)
    return (
        Cron(cron, zone)
        .after(datetime.fromisoformat(moment).replace(tzinfo=z))
        .astimezone(z)
        .strftime("%Y-%m-%d %H:%M %a")
    )


@pytest.mark.parametrize(
    ("cron", "moment", "expected"),
    [
        ("* * * * *", "2027-01-01 00:00", "2027-01-01 00:01 Fri"),
        ("*/15 * * * *", "2027-01-01 00:46", "2027-01-01 01:00 Fri"),
        ("5/20 * * * *", "2027-01-01 00:26", "2027-01-01 00:45 Fri"),
        ("30 6 * * mon-fri", "2027-01-01 06:30", "2027-01-04 06:30 Mon"),
        ("0 9,17 * * *", "2027-01-01 09:00", "2027-01-01 17:00 Fri"),
        ("0 0 31 * *", "2027-01-31 00:00", "2027-03-31 00:00 Wed"),
        ("0 0 29 2 *", "2027-01-01 00:00", "2028-02-29 00:00 Tue"),
        ("0 0 29 2 *", "2096-02-29 00:00", "2104-02-29 00:00 Fri"),
        ("0 12 * dec sun", "2027-01-01 00:00", "2027-12-05 12:00 Sun"),
        ("0 12 * * 7", "2027-01-01 00:00", "2027-01-03 12:00 Sun"),
        ("0 0 13 * fri", "2027-01-01 00:00", "2027-01-08 00:00 Fri"),  # the 13th, or any Friday
        ("@monthly", "2027-12-15 00:00", "2028-01-01 00:00 Sat"),
        ("0 10 * * *", "2027-01-01 09:59", "2027-01-01 10:00 Fri"),
    ],
)
def test_next_time(cron: str, moment: str, expected: str) -> None:
    assert after(cron, moment) == expected


def test_the_time_zone_counts() -> None:
    six = Cron("0 6 * * *", "Africa/Nairobi").after(datetime(2027, 1, 1, tzinfo=UTC))
    assert six == datetime(2027, 1, 1, 3, tzinfo=UTC)


def test_clocks_that_change() -> None:
    # In London, 01:30 doesn't exist on 28 March 2027, and comes twice on 31 October.
    assert after("30 1 * * *", "2027-03-27 12:00", "Europe/London") == "2027-03-28 02:30 Sun"
    autumn = Cron("30 1 * * *", "Europe/London")
    first = autumn.after(datetime(2027, 10, 30, 12, tzinfo=UTC))
    assert first == datetime(2027, 10, 31, 0, 30, tzinfo=UTC)
    assert autumn.after(first) == datetime(2027, 11, 1, 1, 30, tzinfo=UTC)


def test_it_never_skips_or_repeats() -> None:
    """Compared with looking at every single minute."""
    for text in ("*/7 3-5 * * 1,3", "0 */6 10-12 * *", "59 23 * * *"):
        cron = Cron(text)
        moment, start = datetime(2027, 1, 1, tzinfo=UTC), datetime(2027, 1, 1, tzinfo=UTC)
        slow = []
        for i in range(1, 60 * 24 * 14):
            t = start + timedelta(minutes=i)
            if t.minute in cron._minutes and t.hour in cron._hours and cron._on(t.date()):
                slow.append(t)
        for expected in slow:
            moment = cron.after(moment)
            assert moment == expected


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "* * * *",
        "* * * * * *",
        "60 * * * *",
        "* 24 * * *",
        "* * 0 * *",
        "* * * 13 *",
        "* * * * 8",
        "*/0 * * * *",
        "5-1 * * * *",
        "a * * * *",
        "1.5 * * * *",
        "* * * * mon-",
        "-1 * * * *",
        "² * * * *",
    ],
)
def test_mistakes(bad: str) -> None:
    with pytest.raises(ValueError):
        Cron(bad)


def test_a_day_that_never_comes() -> None:
    with pytest.raises(ValueError, match="never"):
        Cron("0 0 30 2 *").after(datetime(2027, 1, 1, tzinfo=UTC))
    with pytest.raises(KeyError):
        Cron("* * * * *", "Africa/Nowhere")
