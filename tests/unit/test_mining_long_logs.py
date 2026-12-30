"""The steps of `desflow discover` that must not slow down with the square of the log.

Each is compared with the plain way to work out the same, on random cases, and timed on
a log in which the plain way takes minutes.
"""

import random
import time
from types import SimpleNamespace

import pytest

from desflow.mining.events import Activity, EventLog
from desflow.mining.numbers import enabled_times
from desflow.mining.pools import find_pools
from desflow.mining.rules import Changing
from desflow.mining.waits import _overtaken, measure_waits


def plain_overtaken(group):
    """The total time for each wait in which the pool worked on what came after it."""
    totals = []
    for wait in group:
        reached, total = wait.ready, 0.0
        for other in sorted(group, key=lambda each: each.start):
            if wait.ready <= other.start < wait.start and other.ready > wait.ready:
                start, end = max(other.start, reached), min(other.end, wait.start)
                if end > start:
                    total, reached = total + end - start, end
        totals.append(total)
    return totals


@pytest.mark.parametrize("seed", range(30))
def test_the_time_spent_on_later_work_is_the_plain_sum(seed):
    draw = random.Random(seed)
    group = []
    for _ in range(draw.randrange(1, 60)):
        # Whole numbers, so that times are often equal
        ready = float(draw.randrange(40))
        start = ready + draw.randrange(20)
        group.append(
            SimpleNamespace(ready=ready, start=start, end=start + draw.randrange(6))
        )
    found = _overtaken(group)
    assert [sum(b - a for a, b in pieces) for pieces in found] == plain_overtaken(group)
    for pieces in found:
        assert all(a < b for a, b in pieces)
        assert all(one[1] < two[0] for one, two in zip(pieces, pieces[1:]))


@pytest.mark.parametrize("seed", range(30))
def test_the_time_an_activity_could_start_is_the_plain_maximum(seed):
    draw = random.Random(seed)
    activities, now = [], 0.0
    for _ in range(80):
        now += draw.randrange(3)
        end = now + draw.randrange(-4, 5)
        start = None if draw.random() < 0.3 else end - draw.randrange(4)
        case, name = str(draw.randrange(3)), draw.choice("abcd")
        activities.append(Activity(case, name, end, start=start))
    parallel = {frozenset("ab"), frozenset("c")}
    log = EventLog(tuple(activities))
    expected = []
    for at, each in enumerate(log.activities):
        before = [
            other.end
            for other in log.activities[:at]
            if other.case == each.case
            and frozenset((other.name, each.name)) not in parallel
            and other.end <= each.end
        ]
        latest = max(before, default=None)
        if latest is not None and each.start is not None:
            latest = min(latest, each.start)
        expected.append(latest)
    assert enabled_times(log, parallel) == expected


def seconds_of(work, *args):
    began = time.process_time()
    work(*args)
    return time.process_time() - began


def test_a_queue_as_long_as_the_log_takes_seconds():
    log = EventLog(
        tuple(
            Activity(
                str(n),
                "pack",
                10.0 * n + 10,
                start=10.0 * n,
                enabled=0.001 * n,
                resource="packer",
            )
            for n in range(20_000)
        )
    )
    assert seconds_of(measure_waits, log, find_pools(log), frozenset()) < 30


def test_a_case_as_long_as_the_log_takes_seconds():
    log = EventLog(
        tuple(
            Activity("m", f"s{n % 9}", float(n), start=n - 1.0) for n in range(50_000)
        )
    )
    assert seconds_of(enabled_times, log, set()) < 10


@pytest.mark.parametrize("seed", range(20))
def test_the_values_of_a_case_at_a_time_are_the_plain_ones(seed):
    draw = random.Random(seed)
    # Whole numbers, so that times are often equal
    times = sorted(float(draw.randrange(20)) for _ in range(30))
    entries = [(time, number) for number, time in enumerate(times)]
    changing = Changing({"a": {"size": entries}})
    for moment in range(-1, 22):
        held = [number for time, number in entries if time <= moment]
        expected = {"size": held[-1]} if held else {}
        assert changing.at("a", float(moment)) == expected
    assert changing.at("b", 5.0) == {}


def test_the_values_of_a_long_case_are_found_in_time():
    entries = [(float(number), number) for number in range(200_000)]
    changing = Changing({"a": {"size": entries}})
    started = time.perf_counter()
    for number in range(0, 200_000, 20):
        assert changing.at("a", float(number)) == {"size": number}
    assert time.perf_counter() - started < 5
