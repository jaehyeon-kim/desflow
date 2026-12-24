"""When a cron expression is due, in a time zone. Nothing here reads a clock."""

import re
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Iterable, List, cast
from zoneinfo import ZoneInfo

from croniter import croniter, croniter_range

from desflow.server.errors import Invalid

# croniter's own random and hashed fields, alone or before a bracket or a slash. The
# names of months and days, such as MAR and THU, have other letters beside theirs
_RANDOM = re.compile(r"(?<![A-Za-z])[RrHh](?![A-Za-z])")
# Any time will do to see that an expression is ever due
_SOME_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)


def check_zone(name: str) -> ZoneInfo:
    """The time zone with a name.

    Args:
        name: An IANA name, such as `Australia/Melbourne`.

    Raises:
        Invalid: If there is none.
    """
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError, OSError):
        raise Invalid(
            f"{name!r} is not a time zone; use a name such as Australia/Melbourne"
        ) from None


def check_cron(expression: str) -> str:
    """Returns the expression with one space between its fields.

    Args:
        expression: Five fields: minute, hour, day of the month, month and weekday.

    Raises:
        Invalid: If it is not a cron expression of five fields, or is never due.
    """
    fields = expression.split()
    cleaned = " ".join(fields)
    if (
        len(fields) != 5
        or _RANDOM.search(cleaned)
        or not cleaned.isascii()
        or not croniter.is_valid(cleaned)
    ):
        raise Invalid(
            f"{expression!r} is not a cron expression of five fields: minute, hour, "
            f"day of the month, month and weekday, such as 0 9 * * 1-5"
        )
    try:
        croniter(cleaned, _SOME_TIME).get_next(datetime)
    except ValueError:
        raise Invalid(f"{expression!r} is never due") from None
    return cleaned


def _repeated(expression: str, moment: datetime) -> bool:
    """Whether a time is the second of two with the same clock time, on the day
    daylight saving ends, of an expression that names its hours. An expression whose
    hours start with `*` is due in both."""
    return moment.fold == 1 and not expression.split()[1].startswith("*")


def next_due(expression: str, zone: tzinfo, after: datetime) -> datetime:
    """The first time after another at which an expression is due.

    Args:
        expression: A checked cron expression.
        zone: Its time zone.
        after: The other time.
    """
    times = croniter(expression, after.astimezone(zone))
    while True:
        moment = times.get_next(datetime)
        if not _repeated(expression, moment):
            return moment


def last_due(
    expression: str, zone: tzinfo, since: datetime, now: datetime, most: int
) -> List[datetime]:
    """The last times, oldest first, at which an expression was due.

    Args:
        expression: A checked cron expression.
        zone: Its time zone.
        since: The earliest time that counts.
        now: The latest time that counts.
        most: How many times to give at most.
    """
    # Looks further and further back, so a schedule that was due every minute of a
    # long stop does not make the server compute each of them
    back = timedelta(hours=1)
    while True:
        start = max(since, now - back)
        # A second earlier, because croniter finds nothing between two equal times
        # It gives the type it is given, which its type stubs do not say
        times = cast(
            Iterable[datetime],
            croniter_range(
                (start - timedelta(seconds=1)).astimezone(zone),
                now.astimezone(zone),
                expression,
            ),
        )
        found = [
            moment
            for moment in times
            if moment >= start and not _repeated(expression, moment)
        ]
        if len(found) >= most or start == since:
            return found[-most:]
        back *= 4
