"""The hours of the week, counted from Monday 00:00 on the clocks of a log's zone."""

import math
from bisect import bisect_right
from datetime import datetime, timedelta, timezone, tzinfo
from itertools import groupby
from typing import Dict, FrozenSet, Iterable, List, Optional, Sequence, Tuple

import numpy as np

HOUR = 3600.0
DAY = 24 * HOUR
WEEK = 7 * DAY
HOURS = 7 * 24
# 1 January 1970 was a Thursday, three days after a Monday
_FROM_MONDAY = 3 * DAY
ALWAYS: FrozenSet[int] = frozenset(range(HOURS))
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def moment_at(seconds: float, zone: Optional[tzinfo]) -> datetime:
    """The moment on the clocks of a zone. `datetime.fromtimestamp` refuses a moment
    before 1970 or after 3000 on Windows.

    Args:
        seconds: Seconds since 1970 in UTC.
        zone: The time zone of the clocks, or None for that of the machine.
    """
    return (_EPOCH + timedelta(seconds=seconds)).astimezone(zone)


class Clocks:
    """Turns seconds since 1970 into seconds since a Monday 00:00 on local clocks.

    Args:
        zone: The time zone of the clocks.
    """

    def __init__(self, zone: tzinfo):
        self._zone = zone
        self._offsets: Dict[int, float] = {}

    def local(self, moment: float) -> float:
        """The moment as local seconds, of which every multiple of `WEEK` is a Monday.

        Args:
            moment: Seconds since 1970 in UTC.
        """
        # An offset changes on the hour or the half hour at most
        slot = int(moment // (HOUR / 2))
        if slot not in self._offsets:
            offset = moment_at(slot * HOUR / 2, self._zone).utcoffset()
            self._offsets[slot] = offset.total_seconds() if offset else 0.0
        return moment + self._offsets[slot] + _FROM_MONDAY

    def locals(self, moments: Iterable[float]) -> np.ndarray:
        """`local` of each moment.

        Args:
            moments: Seconds since 1970 in UTC.
        """
        return np.asarray([self.local(each) for each in moments], dtype=float)

    def monday(self, moment: float) -> datetime:
        """The Monday 00:00 on or before the moment, in the zone of the clocks.

        Args:
            moment: Seconds since 1970 in UTC.
        """
        there = moment_at(moment, self._zone)
        day = there.date() - timedelta(days=there.weekday())
        return datetime(day.year, day.month, day.day, tzinfo=self._zone)


def hour_of_week(local: float) -> int:
    """The hour of the week, from 0 for Monday 00:00, of a time in local seconds.

    Args:
        local: The time, as `Clocks.local` gives it.
    """
    return int(local // HOUR) % HOURS


def covered(first_hour: int, last_hour: int) -> np.ndarray:
    """How often each hour of the week is among the hours from the first to the last.

    Args:
        first_hour: The first hour, in local hours.
        last_hour: The last hour, which counts too.
    """
    hours = np.arange(first_hour, last_hour + 1) % HOURS
    return np.bincount(hours, minlength=HOURS)


def closed_time(open_hours: FrozenSet[int], start: float, end: float) -> float:
    """The seconds between two local times that are outside the open hours.

    Args:
        open_hours: The open hours of the week.
        start: The first local time.
        end: The second local time.
    """
    if len(open_hours) == HOURS or end <= start:
        return 0.0
    return sum(b - a for a, b in closed_pieces(open_hours, start, end))


def closed_pieces(
    open_hours: FrozenSet[int], start: float, end: float
) -> List[Tuple[float, float]]:
    """The times between two local times that are outside the open hours.

    Args:
        open_hours: The open hours of the week.
        start: The first local time.
        end: The second local time.
    """
    found: List[Tuple[float, float]] = []
    if len(open_hours) == HOURS:
        return found
    for hour in range(int(start // HOUR), math.ceil(end / HOUR)):
        if hour % HOURS not in open_hours:
            piece = max(start, hour * HOUR), min(end, (hour + 1) * HOUR)
            if found and found[-1][1] == piece[0]:
                found[-1] = found[-1][0], piece[1]
            else:
                found.append(piece)
    return found


def next_open(open_hours: FrozenSet[int], moment: float) -> float:
    """The first local time at or after the moment that is in an open hour.

    Args:
        open_hours: The open hours of the week.
        moment: A local time.
    """
    if not open_hours or hour_of_week(moment) in open_hours:
        return moment
    hour = int(moment // HOUR) + 1
    while hour % HOURS not in open_hours:
        hour += 1
    return hour * HOUR


def text_of(open_hours: FrozenSet[int]) -> str:
    """The open hours as text, with the days that have the same hours together, such as
    `Mon-Fri 09:00-17:00`.

    Args:
        open_hours: The open hours of the week.
    """
    if len(open_hours) == HOURS:
        return "always"
    names = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
    days = [
        tuple(hour for hour in range(24) if day * 24 + hour in open_hours)
        for day in range(7)
    ]
    parts = []
    for hours, group in groupby(range(7), key=lambda day: days[day]):
        if not hours:
            continue
        same = list(group)
        name = names[same[0]] + (f"-{names[same[-1]]}" if len(same) > 1 else "")
        times = [f"{first:02d}:00-{last + 1:02d}:00" for first, last in spans(hours)]
        parts.append(f"{name} {' and '.join(times)}")
    return ", ".join(parts)


def spans(hours: Sequence[int]) -> List[Tuple[int, int]]:
    """The first and the last of each group of numbers that follow each other.

    Args:
        hours: Hours or days, in order.
    """
    found: List[Tuple[int, int]] = []
    for hour in hours:
        if found and found[-1][1] == hour - 1:
            found[-1] = found[-1][0], hour
        else:
            found.append((hour, hour))
    return found


def overlap(pieces: Sequence[Tuple[float, float]], start: float, end: float) -> float:
    """The seconds between two times that the pieces cover.

    Args:
        pieces: Times from a start to an end, in time order and without an overlap.
        start: The first time.
        end: The second time.
    """
    at = bisect_right(pieces, (start, math.inf))
    total = 0.0
    for a, b in pieces[max(at - 1, 0) :]:
        if a >= end:
            break
        total += max(0.0, min(b, end) - max(a, start))
    return total
