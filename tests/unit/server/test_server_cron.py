"""When a schedule is due, also when daylight saving starts and ends."""

import time
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("croniter")

from desflow.server.cron import (  # noqa: E402
    check_cron,
    check_zone,
    last_due,
    next_due,
)
from desflow.server.errors import Invalid  # noqa: E402

MELBOURNE = check_zone("Australia/Melbourne")


def utc(*parts):
    return datetime(*parts, tzinfo=timezone.utc)


def local(moments):
    return [f"{moment:%d %H:%M %z}" for moment in moments]


def gaps(moments):
    # In UTC, because Python subtracts the clock times of one zone
    moments = [moment.astimezone(timezone.utc) for moment in moments]
    return [b - a for a, b in zip(moments, moments[1:])]


def series(expression, start, end):
    """Every due time of an expression, one after another as a schedule gets them."""
    found, moment = [], next_due(expression, MELBOURNE, start)
    while moment <= end:
        found.append(moment)
        moment = next_due(expression, MELBOURNE, moment)
    return found


@pytest.mark.parametrize(
    "expression", ["0 9 * * 1-5", "*/5 * * * *", "0 0 1 MAR THU", "0 0 29 2 *"]
)
def test_an_expression_of_five_fields_is_taken(expression):
    assert check_cron(f"  {expression.replace(' ', '  ')} ") == expression


@pytest.mark.parametrize(
    "expression",
    [
        "",
        "0 9 * *",
        "0 9 * * * *",
        "@hourly",
        "61 * * * *",
        "R R * * *",
        "H * * * *",
        "R(0-5) * * * *",
        "h/5 * * * *",
        "0 0 30 2 *",
        "0 9 * * someday",
    ],
)
def test_anything_else_is_refused(expression):
    with pytest.raises(Invalid):
        check_cron(expression)


@pytest.mark.parametrize("name", ["", "Mars/Base", "../etc/passwd", "Australia", "/"])
def test_an_unknown_time_zone_is_refused(name):
    with pytest.raises(Invalid, match="is not a time zone"):
        check_zone(name)


def test_when_daylight_saving_starts():
    # 02:00 to 03:00 does not exist on 4 October 2026
    start, end = utc(2026, 10, 2, 20), utc(2026, 10, 4, 20)
    daily = series("30 2 * * *", start, end)
    assert local(daily) == ["04 03:00 +1100", "05 02:30 +1100"]
    hourly = series("0 * * * *", utc(2026, 10, 3, 14), utc(2026, 10, 3, 18))
    assert gaps(hourly) == [timedelta(hours=1)] * 3


def test_when_daylight_saving_ends():
    # 02:00 to 03:00 comes twice on 4 April 2027
    start, end = utc(2027, 4, 3, 13), utc(2027, 4, 3, 18)
    assert local(series("30 2 * * *", start, end)) == ["04 02:30 +1100"]
    twice = series("*/30 2 * * *", start, end)
    assert local(twice) == ["04 02:00 +1100", "04 02:30 +1100"]
    hourly = series("0 * * * *", start, end)
    assert gaps(hourly) == [timedelta(hours=1)] * 4


@pytest.mark.parametrize("expression", ["30 2 * * *", "*/30 2 * * *", "*/20 * * * *"])
@pytest.mark.parametrize("day", [utc(2026, 10, 3), utc(2027, 4, 3)])
def test_the_times_of_a_stop_are_those_one_by_one(expression, day):
    end = day + timedelta(days=2)
    every = series(expression, day - timedelta(seconds=1), end)
    assert last_due(expression, MELBOURNE, day, end, 1000) == every
    assert last_due(expression, MELBOURNE, day, end, 3) == every[-3:]
    assert last_due(expression, MELBOURNE, day, end, 1) == every[-1:]


def test_both_ends_count_and_nothing_before_them():
    due = utc(2026, 5, 1, 9)
    found = last_due("0 9 * * *", timezone.utc, due, due, 5)
    assert found == [due]
    later = due + timedelta(seconds=1)
    assert last_due("0 9 * * *", timezone.utc, later, later, 5) == []


def test_a_long_stop_costs_little():
    now = utc(2026, 5, 1)
    before = time.perf_counter()
    found = last_due("* * * * *", timezone.utc, now - timedelta(days=3650), now, 10)
    assert len(found) == 10 and found[-1] == now
    assert time.perf_counter() - before < 1
