"""Scenario steps at a time of day, and the order in which a run applies its steps.

A step has `at`, a time from the start of the run, or `daily`, a time on the clocks of
the run's time zone, with the `days` of the week on which it applies.
"""

import heapq
import re
from datetime import date, datetime, time, timedelta, timezone, tzinfo
from typing import Any, Dict, Iterator, List, Mapping, Optional, Sequence, Tuple

from desflow.utils import suggestion

DAYS = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
# The keys that say when a step applies; the others say what it does
TIME_KEYS = frozenset({"at", "daily", "days"})
WEEK = 7 * 24 * 3600.0

_CLOCK = re.compile(r"(\d{1,2}):(\d{2})(?::(\d{2}))?")

# When a step applies on the simulation clock, its place in the list, and the step
Due = Tuple[float, int, Mapping[str, Any]]


def checked_daily(value: Any) -> str:
    """The time of day of a step, as `HH:MM`, or `HH:MM:SS` when it has seconds.

    Args:
        value: The `daily` of a step.

    Raises:
        ValueError: If it is not a time of day as text.
    """
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        raise ValueError(
            f"a scenario step's daily is a time of day in quotes, such as '17:00', "
            f"got the number {value!r}; YAML reads 17:00 without quotes as a number"
        )
    found = _CLOCK.fullmatch(value) if isinstance(value, str) else None
    parts = [int(part or 0) for part in found.groups()] if found else []
    if not parts or parts[0] > 23 or max(parts[1:]) > 59:
        raise ValueError(
            f"a scenario step's daily is a time of day from '00:00' to '23:59', such "
            f"as '17:00', got {value!r}"
        )
    clock = time(parts[0], parts[1], parts[2])
    return clock.isoformat("seconds" if clock.second else "minutes")


def checked_days(value: Any) -> List[str]:
    """The days of a step, from `mon` to `sun`, in the order of the week.

    Args:
        value: The `days` of a step: a day, a range such as `mon-fri`, or a list of
            them. A range can go over the end of the week, as `sat-mon` does.

    Raises:
        ValueError: If it names no day or something that is not a day.
    """
    given = [value] if isinstance(value, str) else value
    if not isinstance(given, (list, tuple)) or not given:
        raise ValueError(
            f"a scenario step's days are days from mon to sun, as a list or a range "
            f"such as mon-fri, got {value!r}"
        )
    found = set()
    for part in given:
        ends = part.strip().lower().split("-") if isinstance(part, str) else []
        ends = [end.strip() for end in ends]
        unknown = [end for end in ends if end not in DAYS]
        if len(ends) not in (1, 2) or unknown:
            raise ValueError(
                f"a scenario step's days are mon, tue, wed, thu, fri, sat and sun, or "
                f"a range such as mon-fri, got {part!r}"
                + (suggestion(unknown[0], DAYS) if unknown else "")
            )
        first, last = DAYS.index(ends[0]), DAYS.index(ends[-1])
        found |= {(first + n) % 7 for n in range((last - first) % 7 + 1)}
    return [DAYS[number] for number in sorted(found)]


def when_of(step: Mapping[str, Any]) -> str:
    """When a step applies, for a message: `at 30 s`, or `daily at 08:00`.

    Args:
        step: A checked step.
    """
    if step.get("daily") is None:
        return f"at {step['at']:g} s"
    days = step.get("days")
    return f"daily at {step['daily']}" + (f" on {', '.join(days)}" if days else "")


def has_daily(steps: Sequence[Mapping[str, Any]]) -> bool:
    """Whether a step applies at a time of day.

    Args:
        steps: The steps.
    """
    return any(step.get("daily") is not None for step in steps)


def instant(day: date, clock: time, zone: tzinfo) -> datetime:
    """The first moment at which the clocks of a zone show a time on a day.

    On a day whose clocks skip the time, it is the first moment after the gap.

    Args:
        day: The day.
        clock: The time of day.
        zone: The time zone.

    Returns:
        datetime: The moment, in UTC.
    """
    local = datetime.combine(day, clock, tzinfo=zone)
    moment = local.astimezone(timezone.utc)
    if moment.astimezone(zone).replace(tzinfo=None) == local.replace(tzinfo=None):
        return moment
    # The clocks skip this time. The change lies between the two readings of it, the
    # one with the offset after the change and the one with the offset before
    low = local.replace(fold=1).astimezone(timezone.utc)
    before = low.astimezone(zone).utcoffset()
    seconds = int((moment - low).total_seconds())
    first, last = 0, seconds
    while last - first > 1:
        middle = (first + last) // 2
        if (low + timedelta(seconds=middle)).astimezone(zone).utcoffset() == before:
            first = middle
        else:
            last = middle
    return low + timedelta(seconds=last)


def _daily_steps(
    steps: Sequence[Tuple[int, Mapping[str, Any]]],
    start: datetime,
    zone: tzinfo,
    begin: float,
) -> Iterator[Due]:
    """The daily steps from `begin` on, for ever, in time order."""
    zero = start.astimezone(timezone.utc)
    clocks = [
        (index, step, time.fromisoformat(step["daily"]), step.get("days") or DAYS)
        for index, step in steps
    ]
    day = (zero + timedelta(seconds=begin)).astimezone(zone).date()
    while True:
        name = DAYS[day.weekday()]
        # By the time of day too: on a day whose clocks skip an hour, all the steps in
        # it apply at one moment, and the last of them has to win
        due = sorted(
            (
                ((instant(day, clock, zone) - zero).total_seconds(), clock, index, step)
                for index, step, clock, days in clocks
                if name in days
            ),
            key=lambda each: each[:3],
        )
        yield from ((at, i, step) for at, _, i, step in due if at >= begin)
        try:
            day += timedelta(days=1)
        except OverflowError:  # after the year 9999
            return


def due_steps(
    steps: Sequence[Mapping[str, Any]],
    begin: float,
    start: Optional[datetime],
    zone: Optional[tzinfo],
) -> Iterator[Due]:
    """The steps in the order in which a run applies them. Steps of one time come in
    the order in which they are written. With a daily step the steps never end.

    Args:
        steps: The checked steps.
        begin: The simulation clock when the run starts, from which `at` counts.
        start: The logical time at 0 on the simulation clock, for daily steps.
        zone: The time zone of the run, for daily steps.

    Raises:
        ValueError: If a step is daily and there is no `start`.
    """
    fixed = sorted(
        (
            (begin + step["at"], index, step)
            for index, step in enumerate(steps)
            if step.get("daily") is None
        ),
        key=lambda each: each[:2],
    )
    daily = [(n, step) for n, step in enumerate(steps) if step.get("daily") is not None]
    if not daily:
        return iter(fixed)
    if start is None or zone is None:
        raise ValueError(
            "a scenario step with daily needs simulation.logical_start_time, which "
            "says what time of day the run starts at"
        )
    return heapq.merge(
        fixed, _daily_steps(daily, start, zone, begin), key=lambda each: each[:2]
    )


def order_of_steps(
    steps: Sequence[Mapping[str, Any]],
    begin: float,
    start: Optional[datetime],
    zone: Optional[tzinfo],
) -> List[int]:
    """The places of the steps in the order in which a run applies them, for a check
    of each: up to a week after the last step with `at`, when every daily step has
    applied.

    Args:
        steps: The checked steps.
        begin: As for `due_steps`.
        start: As for `due_steps`.
        zone: As for `due_steps`.

    Raises:
        ValueError: As `due_steps` does.
    """
    last = max((step["at"] for step in steps if step.get("daily") is None), default=0)
    # A day more than a week, for a week in which the clocks change
    end = begin + last + WEEK + WEEK / 7
    found = []
    for at, index, step in due_steps(steps, begin, start, zone):
        if at > end:
            break
        found.append(index)
    return found


def value_before(
    steps: Sequence[Mapping[str, Any]], begin: float, start: datetime, zone: tzinfo
) -> Dict[Tuple[str, Optional[str]], Mapping[str, Any]]:
    """The last daily step before the start of the run for each path and key, and for
    each arrival that a step switches, as `("", name)`. What a daily step sets at the
    start itself is left out.

    Args:
        steps: The checked steps.
        begin: As for `due_steps`.
        start: As for `due_steps`.
        zone: As for `due_steps`.
    """
    daily = [(n, s) for n, s in enumerate(steps) if s.get("daily") is not None]
    found: Dict[Tuple[str, Optional[str]], Mapping[str, Any]] = {}
    if daily:
        for at, _index, step in _daily_steps(daily, start, zone, begin - WEEK * 8 / 7):
            if at > begin:
                break
            changed: List[Tuple[str, Optional[str]]] = []
            if step.get("path") is not None:
                changed.append((step["path"], step.get("key")))
            for switch in ("activate", "deactivate"):
                names = step.get(switch) or []
                changed += [
                    ("", name)
                    for name in ([names] if isinstance(names, str) else names)
                ]
            for each in changed:
                if at == begin:
                    found.pop(each, None)
                else:
                    found[each] = step
    return found
