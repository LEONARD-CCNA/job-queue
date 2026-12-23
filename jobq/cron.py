"""Times written the way cron does: minute, hour, day of the month, month, day of the week."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

MONTHS = {
    name: i
    for i, name in enumerate(["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], 1)
}
DAYS = {name: i for i, name in enumerate(["sun", "mon", "tue", "wed", "thu", "fri", "sat"])}
SHORT = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
}


def _part(text: str, low: int, high: int, names: dict[str, int], what: str) -> frozenset[int]:
    """Reads one of the five parts, like */15 or 1-5 or 0,30, into the set of values it allows."""

    def number(word: str) -> int:
        value = names.get(word.lower(), int(word) if word.isascii() and word.isdigit() else -1)
        if not low <= value <= high:
            raise ValueError(f'"{word}" isn\'t a {what}: it goes from {low} to {high}')
        return value

    allowed: set[int] = set()
    for piece in text.split(","):
        span, slash, step = piece.partition("/")
        if slash and not (step.isascii() and step.isdigit() and int(step) > 0):
            raise ValueError(f'"{piece}" needs a whole number after the slash')
        if span == "*":
            first, last = low, high
        elif "-" in span:
            a, _, b = span.partition("-")
            first, last = number(a), number(b)
            if first > last:
                raise ValueError(f'"{span}" goes backwards')
        else:
            first = number(span)
            last = high if slash else first
        allowed.update(range(first, last + 1, int(step) if slash else 1))
    return frozenset(allowed)


@dataclass(frozen=True)
class Cron:
    """
    A repeating time in some time zone.

    When clocks go forward, a time that's skipped runs right after the gap. When they go back, a time that comes twice
    runs once, the first time round. Kenya's clocks don't change, but a schedule for London has to survive it.
    """

    text: str
    zone: str = "UTC"
    _minutes: frozenset[int] = field(init=False, repr=False, compare=False)
    _hours: frozenset[int] = field(init=False, repr=False, compare=False)
    _days: frozenset[int] = field(init=False, repr=False, compare=False)
    _months: frozenset[int] = field(init=False, repr=False, compare=False)
    _weekdays: frozenset[int] = field(init=False, repr=False, compare=False)
    _either_day: bool = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        parts = SHORT.get(self.text.strip().lower(), self.text).split()
        if len(parts) != 5:
            raise ValueError(f'"{self.text}" needs five parts: minute, hour, day, month, weekday')
        minute, hour, day, month, weekday = parts
        put = object.__setattr__
        put(self, "_minutes", _part(minute, 0, 59, {}, "minute"))
        put(self, "_hours", _part(hour, 0, 23, {}, "hour"))
        put(self, "_days", _part(day, 1, 31, {}, "day of the month"))
        put(self, "_months", _part(month, 1, 12, MONTHS, "month"))
        put(
            self, "_weekdays", frozenset(d % 7 for d in _part(weekday, 0, 7, DAYS, "day of the week"))
        )  # 0 and 7 are both Sunday
        # An odd old rule of cron: if both days are given, either one is enough.
        put(self, "_either_day", not day.startswith("*") and not weekday.startswith("*"))
        ZoneInfo(self.zone)

    def _on(self, day: date) -> bool:
        if day.month not in self._months:
            return False
        by_date, by_weekday = day.day in self._days, day.isoweekday() % 7 in self._weekdays
        return by_date or by_weekday if self._either_day else by_date and by_weekday

    def after(self, moment: datetime) -> datetime:
        """The first time after a moment, in UTC."""
        if moment.tzinfo is None:
            raise ValueError("the moment needs a time zone")
        zone = ZoneInfo(self.zone)
        day = moment.astimezone(zone).date()
        for _ in range(366 * 9):  # 29 February can be eight years away
            if self._on(day):
                for hour in sorted(self._hours):
                    for minute in sorted(self._minutes):
                        # fold=0 means the first of two, and for a time that's skipped it gives one just after the gap.
                        found = datetime(day.year, day.month, day.day, hour, minute, tzinfo=zone).astimezone(UTC)
                        if found > moment:
                            return found
            day += timedelta(days=1)
        raise ValueError(f'"{self.text}" never comes')
