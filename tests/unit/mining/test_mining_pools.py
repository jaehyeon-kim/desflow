"""The hours of the week, and `find_pools`: who does what, how many at once, and when."""

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from desflow.mining import Activity, EventLog
from desflow.mining.numbers import Arrivals
from desflow.mining.pools import Pools, find_pools, member_hours, pool_table
from desflow.mining.settings import Settings
from desflow.mining.timetable import Replay, Timetable
from desflow.mining.week import (
    ALWAYS,
    HOUR,
    WEEK,
    Clocks,
    closed_pieces,
    closed_time,
    covered,
    hour_of_week,
    moment_at,
    next_open,
    overlap,
    text_of,
)

SEOUL = ZoneInfo("Asia/Seoul")
SYDNEY = ZoneInfo("Australia/Sydney")
MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
# 09:00 to 17:00 from Monday to Friday
OFFICE = frozenset(day * 24 + hour for day in range(5) for hour in range(9, 17))


def test_a_local_time_counts_from_a_monday_on_the_clocks_of_the_zone():
    # 08:00 on a Monday in Seoul is still Sunday in UTC
    moment = datetime(2026, 3, 2, 8, tzinfo=SEOUL).timestamp()
    assert hour_of_week(Clocks(SEOUL).local(moment)) == 8
    assert hour_of_week(Clocks(timezone.utc).local(moment)) == 6 * 24 + 23
    assert Clocks(SEOUL).monday(moment) == datetime(2026, 3, 2, tzinfo=SEOUL)
    assert Clocks(timezone.utc).monday(moment) == datetime(
        2026, 2, 23, tzinfo=timezone.utc
    )


def test_the_clocks_have_no_first_or_last_year():
    # `datetime.fromtimestamp` refuses these on Windows
    for year in (1901, 1969, 3500, 9998):
        moment = datetime(year, 7, 1, 13, 45, 30, 250000, tzinfo=SEOUL)
        since = moment - datetime(1970, 1, 1, tzinfo=timezone.utc)
        there = moment_at(since.total_seconds(), SEOUL)
        assert (there, there.hour, there.tzinfo) == (moment, 13, SEOUL)


def test_an_hour_stays_the_same_when_the_clocks_change():
    # Daylight saving time ends in Sydney on 5 April 2026
    clocks = Clocks(SYDNEY)
    for day in (3, 6):
        moment = datetime(2026, 4, day, 9, 30, tzinfo=SYDNEY).timestamp()
        assert hour_of_week(clocks.local(moment)) % 24 == 9


def test_how_often_each_hour_was_covered():
    counts = covered(0, 7 * 24 + 1)
    assert counts[0] == counts[1] == 2 and set(counts[2:]) == {1}


def test_closed_time_is_what_the_open_hours_leave():
    friday, monday = (4 * 24 + 16) * HOUR, WEEK + 10 * HOUR
    # 17:00 on Friday to 09:00 on Monday is 64 hours
    assert closed_time(OFFICE, friday, monday) == 64 * HOUR
    assert closed_pieces(OFFICE, friday, monday) == [
        ((4 * 24 + 17) * HOUR, WEEK + 9 * HOUR)
    ]
    assert closed_time(ALWAYS, friday, monday) == 0
    assert closed_time(OFFICE, 10 * HOUR, 11 * HOUR) == 0


def test_the_next_open_moment():
    assert next_open(OFFICE, 10.5 * HOUR) == 10.5 * HOUR
    assert next_open(OFFICE, 3 * HOUR) == 9 * HOUR
    assert next_open(OFFICE, (4 * 24 + 17) * HOUR) == WEEK + 9 * HOUR


def test_overlap_with_pieces():
    pieces = [(0.0, 10.0), (20.0, 30.0), (40.0, 50.0)]
    assert overlap(pieces, 5, 45) == 5 + 10 + 5
    assert overlap(pieces, 10, 20) == 0
    assert overlap([], 0, 10) == 0


@pytest.mark.parametrize(
    "hours, text",
    [
        (OFFICE, "Mon-Fri 09:00-17:00"),
        (ALWAYS, "always"),
        (
            frozenset({9, 13, 24 + 9}),
            "Mon 09:00-10:00 and 13:00-14:00, Tue 09:00-10:00",
        ),
    ],
    ids=["office", "always", "two spans"],
)
def test_open_hours_as_text(hours, text):
    assert text_of(hours) == text


def act(name, resource, start, minutes=10.0, case="1"):
    end = start + minutes * 60
    return Activity(case, name, end, start=start, resource=resource)


def weeks(count, hours=range(9, 17), days=range(5)):
    """The start of each open hour of some weeks."""
    return [
        MONDAY + week * WEEK + (day * 24 + hour) * HOUR
        for week in range(count)
        for day in days
        for hour in hours
    ]


def test_resources_that_do_the_same_activities_are_one_pool():
    log = EventLog(
        tuple(
            act(name, who, at + 100 * n)
            for at in weeks(2)
            for n, (name, who) in enumerate(
                [("Pick", "ann"), ("Pick", "bob"), ("Pack", "cy"), ("Pack", "di")]
            )
        )
    )
    found = find_pools(log)
    assert pool_table(found) == {"pick_pool": ["ann", "bob"], "pack_pool": ["cy", "di"]}
    assert found.of == {"Pick": "pick_pool", "Pack": "pack_pool"}
    assert not found.assumed and found.merged == ()
    # Two members, one activity at a time each, in the office hours only
    pool = found.pools["pick_pool"]
    assert pool.open_hours == OFFICE
    assert {pool.capacity[hour] for hour in OFFICE} == {2}
    assert member_hours(found, "ann") == OFFICE
    assert member_hours(found, "nobody") == ALWAYS


def test_groups_that_share_an_activity_are_joined():
    # Each does its own activity most, and both do half of the checks
    log = EventLog(
        tuple(
            act(name, who, MONDAY + 1000 * n)
            for n, (name, who) in enumerate(
                [("Pick", "ann"), ("Pick", "ann"), ("Check", "ann")] * 10
                + [("Pack", "bob"), ("Pack", "bob"), ("Check", "bob")] * 10
            )
        )
    )
    found = find_pools(log)
    assert found.merged == ("Check",)
    assert [each.members for each in found.pools.values()] == [("ann", "bob")]
    assert set(found.of) == {"Pick", "Pack", "Check"}


def test_a_member_who_works_other_hours_changes_the_capacity():
    log = EventLog(
        tuple(act("Pick", "ann", at) for at in weeks(4))
        + tuple(act("Pick", "bob", at) for at in weeks(4, hours=range(13, 17)))
    )
    pool = find_pools(log).pools["pick_pool"]
    assert pool.capacity[9] == 1 and pool.capacity[14] == 2 and pool.capacity[20] == 0


def test_a_resource_that_holds_several_at_once():
    # An oven with three trays, and one moment with a fourth
    trays = [
        act("Bake", "oven", MONDAY + 3600 * hour + tray, minutes=50)
        for hour in range(20)
        for tray in range(3)
    ]
    log = EventLog((*trays, act("Bake", "oven", MONDAY + 60, minutes=1)))
    assert find_pools(log).pools["oven"].units == {"oven": 3}


def test_an_interruption_is_no_work():
    # Every long job stops from 12:00 to 14:00, when a short one is done
    noon = [(at + 3 * HOUR, at + 5 * HOUR) for at in weeks(4, hours=[9])]
    long = [
        Activity("1", "Repair", b + 3 * HOUR, start=a - 3 * HOUR, resource="ann")
        for a, b in noon
    ]
    paused = [replace(job, pauses=(gap,)) for job, gap in zip(long, noon, strict=True)]
    short = [act("Call", "ann", a, minutes=100) for a, _ in noon]
    assert find_pools(EventLog((*long, *short))).pools["ann"].units == {"ann": 2}
    assert find_pools(EventLog((*paused, *short))).pools["ann"].units == {"ann": 1}
    # With no short job, nobody is seen at work in those two hours
    hours = find_pools(EventLog(tuple(paused))).pools["ann"].open_hours
    assert {hour % 24 for hour in hours} == {9, 10, 11, 14, 15, 16}


def test_an_activity_that_nobody_does_needs_no_resource():
    log = EventLog(
        (
            act("Pay", None, MONDAY),
            act("Pay", None, MONDAY + 50),
            act("Pick", "ann", MONDAY + 100),
        )
    )
    assert find_pools(log).of == {"Pick": "ann"}


def test_a_log_without_resources_gets_a_pool_for_each_activity():
    log = EventLog(
        (
            act("Pick", None, MONDAY),
            act("Pick", None, MONDAY + 60),
            act("Pack", None, MONDAY + 900),
        )
    )
    found = find_pools(log)
    assert found.assumed and pool_table(found) == {}
    assert {name: pool.capacity[0] for name, pool in found.pools.items()} == {
        "pick_pool": 2,
        "pack_pool": 1,
    }
    # Without starts there is nothing to count
    ends = find_pools(log.reduced(starts=False, enabled=False))
    assert ends.assumed and not ends.pools


def test_a_short_log_and_one_at_all_hours_are_always_open():
    short = EventLog(tuple(act("Pick", "ann", at) for at in weeks(1)[:8]))
    every = EventLog(
        tuple(act("Pick", "ann", at) for at in weeks(3, range(24), range(7)))
    )
    for log in (short, every):
        assert find_pools(log).pools["ann"].open_hours == ALWAYS


def test_an_empty_hour_between_two_open_ones_is_open():
    noon = (2 * 24 + 12) * HOUR
    starts = [at for at in weeks(3) if (at - MONDAY) % WEEK != noon]
    log = EventLog(tuple(act("Pick", "ann", at) for at in starts))
    assert find_pools(log).pools["ann"].open_hours == OFFICE


@pytest.mark.parametrize("noon", [{12}, {12, 13}], ids=["one hour", "two hours"])
def test_a_break_at_noon_on_every_day_is_closed(noon):
    log = EventLog(
        tuple(act("Pick", "ann", at) for at in weeks(3, set(range(9, 17)) - noon))
    )
    hours = {day * 24 + hour for day in range(5) for hour in noon}
    assert find_pools(log).pools["ann"].open_hours == OFFICE - hours


def _four_weeks(starts):
    """Work that starts at these hours on each weekday, and how long it takes on one day
    and on the next."""
    return tuple(
        replace(act("Pick", "ann", at), end=at + lengths[day % 2] * HOUR)
        for day in range(28)
        if day % 7 < 5
        for hour, *lengths in starts
        for at in [MONDAY + (day * 24 + hour) * HOUR]
    )


def test_work_that_is_finished_after_closing_time_does_not_open_the_evening():
    # The last work of a day begins at 16:30, and ends at 17:42 or 18:42
    day = [*((hour, 0.8, 0.8) for hour in range(9, 16)), (16.5, 1.2, 2.2)]
    found = find_pools(EventLog(_four_weeks(day)))
    assert found.pools["ann"].open_hours == OFFICE
    # With a start on each evening, the evening is a part of the day
    found = find_pools(EventLog(_four_weeks([*day, (18.8, 0.1, 0.1)])))
    assert {17, 18} < {hour % 24 for hour in found.pools["ann"].open_hours}


def test_the_pool_shows_that_the_place_is_closed_when_one_member_cannot():
    # Each of three does the last work of a day in turn, which ends after closing time
    names = ("ann", "bob", "cy")
    office = [
        act("Check", names[n % 3], at, minutes=50) for n, at in enumerate(weeks(4))
    ]
    late = [
        act("Check", names[n % 3], at + 0.5 * HOUR, minutes=70 + 40 * (n % 2))
        for n, at in enumerate(weeks(4, hours=[16]))
    ]
    pool = find_pools(EventLog((*office, *late))).pools["check_pool"]
    assert pool.open_hours == OFFICE


def test_one_long_work_on_each_day_keeps_its_hours():
    found = find_pools(EventLog(_four_weeks([(9.0, 7.0, 8.0)])))
    hours = found.pools["ann"].open_hours
    assert {hour for hour in OFFICE if hour % 24 < 16} <= hours <= OFFICE


def test_the_hours_are_those_of_the_zone():
    shift = datetime(2026, 3, 2, tzinfo=SEOUL).timestamp() - MONDAY
    log = EventLog(tuple(act("Pick", "ann", at + shift) for at in weeks(2)), zone=SEOUL)
    assert find_pools(log).pools["ann"].open_hours == OFFICE
    assert timedelta(seconds=shift) == timedelta(hours=-9)


def test_a_run_lasts_until_the_last_arrival_that_it_replays():
    first = datetime(2026, 3, 2, 0, 59, tzinfo=timezone.utc).timestamp()
    replay = Replay("arrivals.csv", first, first + 120, 3)
    arrivals = Arrivals(None, None, first, first + 120, 3)
    pools = Pools({}, {}, assumed=True)
    clocks = Clocks(timezone.utc)
    drawn = Timetable(arrivals, pools, clocks, "Shop", "cases")
    played = Timetable(arrivals, pools, clocks, "Shop", "cases", replay)
    assert drawn.run()["until"] == "1 hours" and played.run()["until"] == "2 hours"


def test_two_pools_that_do_one_activity_most_have_names_of_their_own():
    work = {"a": {"Check": 500, "Audit": 400}, "b": {"Check": 50, "Pay": 40}}
    counted = [
        (name, f"{who}{n}")
        for who, counts in work.items()
        for n in (1, 2)
        for name, count in counts.items()
        for _ in range(count)
    ]
    log = EventLog(
        tuple(
            act(name, who, MONDAY + 1000 * n) for n, (name, who) in enumerate(counted)
        )
    )
    table = pool_table(find_pools(log))
    assert table == {"check_pool": ["a1", "a2"], "check_pool_2": ["b1", "b2"]}


def test_a_pool_whose_work_is_spread_thinly_is_open_when_it_was_seen_at_work():
    # One short activity a day, at another hour each time
    log = EventLog(
        tuple(
            act("Pick", "ann", MONDAY + (day * 24 + 9 + n % 8) * HOUR)
            for n, day in enumerate(d for d in range(420) if d % 7 < 5)
        )
    )
    pool = find_pools(log, Settings(confidence=0.4)).pools["ann"]
    assert pool.open_hours and pool.open_hours <= OFFICE
