"""The numbers of a model: service times, arrivals and estimated start times."""

import random
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest
from test_mining_miner import log_of

from desflow.mining import Activity, EventLog
from desflow.mining.miner import discover_order
from desflow.mining.numbers import (
    chosen_times,
    _hourly_rates,
    _narrow_bins,
    concurrent,
    enabled_times,
    estimate_starts,
    fit_times,
    fit_values,
    measure_arrivals,
    measure_services,
)
from desflow.mining.pools import Pool, Pools
from desflow.mining.week import ALWAYS, HOUR, HOURS, WEEK, Clocks

MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
OFFICE = frozenset(day * 24 + hour for day in range(5) for hour in range(9, 17))


def test_an_exponential_time_is_written_with_its_mean():
    rng = random.Random(1)
    found = fit_times([rng.expovariate(1 / 300) for _ in range(2000)])
    assert found.settings["dist"] == "exponential"
    assert found.settings["mean"] == pytest.approx(300, rel=0.07)
    assert found.count == 2000 and found.note == ""


def test_times_that_no_family_fits_are_written_as_a_histogram():
    rng = random.Random(1)
    values = [rng.gauss(100, 2) for _ in range(500)]
    values += [rng.gauss(1000, 2) for _ in range(500)]
    found = fit_times(values)
    assert found.settings["dist"] == "empirical" and "histogram" in found.note
    assert len(found.settings["counts"]) == 20


def _mean_of(settings):
    edges, counts = settings["edges"], settings["counts"]
    middles = [(low + high) / 2 for low, high in zip(edges, edges[1:])]
    return sum(m * n for m, n in zip(middles, counts)) / sum(counts)


def test_the_bins_are_narrow_where_the_times_are():
    """Two groups of times and one that is very long, as a weekend that was logged as
    work. Bins of equal width put all others in the first, which is far too long."""
    rng = random.Random(1)
    times = [rng.gauss(60, 5) for _ in range(1500)] + [
        rng.gauss(600, 20) for _ in range(500)
    ]
    found = fit_times([*times, 325_223.0])
    assert found.settings["dist"] == "empirical" and len(found.settings["counts"]) == 20
    assert _mean_of(found.settings) == pytest.approx(found.mean, rel=0.05)
    # Without the long one, equal bins keep the mean and stay as they were
    edges = fit_times(times).settings["edges"]
    widths = [high - low for low, high in zip(edges, edges[1:])]
    assert max(widths) == pytest.approx(min(widths), rel=0.01)


def test_a_bin_that_holds_one_value_many_times_is_not_divided_for_ever():
    found = _narrow_bins([1.0] * 500 + [2.0] * 500 + [1e6], 200)
    edges = found["edges"]
    assert all(low < high for low, high in zip(edges, edges[1:]))
    assert sum(found["counts"]) == 1001 and len(edges) == len(found["counts"]) + 1


def test_a_sample_of_a_long_list_keeps_its_order():
    """In sorted values a fit finds a trend, and says so."""
    rng = random.Random(1)
    times = [rng.expovariate(1 / 300) for _ in range(30_000)]
    result = fit_values(times)
    assert len(result.values) == 20_000 and not result.warnings
    assert min(result.values) == min(times) and max(result.values) == max(times)


def test_few_times_are_marked():
    assert "fewer than 20" in fit_times([1.0, 2.0, 5.0]).note


def pools_of(hours):
    return Pools(
        {"ann": Pool("ann", ("ann",), {"ann": 1}, {"ann": hours})}, {"A": "ann"}
    )


def test_a_service_time_leaves_out_pauses_and_closed_hours():
    # 16:00 to 10:00 on the next day, with 16 closed hours and a pause of 30 minutes
    start = MONDAY + 16 * HOUR
    log = EventLog(
        (
            Activity(
                "1",
                "A",
                start + 18 * HOUR,
                start=start,
                resource="ann",
                pauses=((start + 600, start + 2400),),
            ),
        )
    )
    # 17:00 to 09:00 is closed, so 2 hours are left, less the pause
    found = measure_services(log, pools_of(OFFICE))
    assert found.times["A"].mean == 1.5 * HOUR and found.crossed == {"A": 1}
    always = measure_services(log, pools_of(ALWAYS))
    assert always.times["A"].mean == 17.5 * HOUR and always.crossed == {}


def test_work_that_names_nobody_has_the_hours_of_its_pool():
    start = MONDAY + 16 * HOUR
    log = EventLog((Activity("1", "A", start + 18 * HOUR, start=start),))
    assert measure_services(log, pools_of(OFFICE)).times["A"].mean == 2 * HOUR


@pytest.mark.parametrize(
    "start, end, pause, worked",
    [
        # Work that ends in the evening went on after closing time
        (16.5, 18.5, None, 2),
        (16, 34, (17, 33), 2),
        # Only the part of the pause in the open hours is taken off once more
        (16, 34, (16.5, 33), 1.5),
    ],
    ids=["into the evening", "paused at night", "paused before the night"],
)
def test_which_closed_hours_are_not_work(start, end, pause, worked):
    pauses = () if pause is None else (tuple(MONDAY + each * HOUR for each in pause),)
    times = {"start": MONDAY + start * HOUR, "end": MONDAY + end * HOUR}
    log = EventLog((Activity("1", "A", resource="ann", pauses=pauses, **times),))
    found = measure_services(log, pools_of(OFFICE))
    assert found.times["A"].mean == worked * HOUR and found.crossed == {"A": 1}


def test_an_activity_that_takes_no_time_has_no_service():
    log = EventLog((Activity("1", "A", MONDAY, start=MONDAY, resource="ann"),))
    assert measure_services(log, pools_of(ALWAYS)).times == {}


def arrivals(rate_at, weeks=8, seed=4):
    """One activity for each case of a Poisson process whose rate changes each hour."""
    rng = random.Random(seed)
    found = []
    for hour in range(weeks * HOURS):
        at = hour * HOUR
        while (rate := rate_at(hour % HOURS)) > 0:
            at += rng.expovariate(rate) * HOUR
            if at >= (hour + 1) * HOUR:
                break
            found.append(MONDAY + at)
    return EventLog(
        tuple(Activity(str(n), "A", at, start=at) for n, at in enumerate(found))
    )


def test_a_constant_rate_gives_gaps_and_no_rates():
    found = measure_arrivals(arrivals(lambda hour: 2.0))
    assert found.rates is None
    assert found.times.settings["mean"] == pytest.approx(HOUR / 2, rel=0.1)


def test_rates_follow_the_hours_of_the_week():
    found = measure_arrivals(arrivals(lambda hour: 6.0 if hour in OFFICE else 0.0))
    rates = found.rates
    assert {hour for hour in range(HOURS) if rates[hour] > 0} == OFFICE
    # Hours that do not differ by more than chance share one rate
    assert len(set(rates)) == 2
    assert max(rates) == pytest.approx(6, rel=0.1)


def test_a_log_that_ends_in_the_middle_of_a_day_has_no_false_rates():
    found = 0
    for seed in range(30):
        draw, moments = random.Random(seed), [MONDAY + 13 * HOUR]
        while len(moments) < 2500:
            moments.append(moments[-1] + draw.expovariate(1 / 300))
        found += _hourly_rates(Clocks(timezone.utc).locals(moments)) is not None
    assert found == 0


def test_a_log_shorter_than_a_week_has_no_rates():
    log = arrivals(lambda hour: 6.0 if hour in OFFICE else 0.0, weeks=1)
    short = EventLog(tuple(e for e in log.activities if e.end < MONDAY + WEEK / 2))
    assert measure_arrivals(short).rates is None


def test_one_case_has_no_gaps():
    found = measure_arrivals(EventLog((Activity("1", "A", MONDAY),)))
    assert found.times is None and found.count == 1


def test_which_activities_do_not_wait_for_each_other():
    tree = discover_order(log_of(["abcd", "acbd"])).tree
    assert concurrent(tree) == {frozenset("bc")}


def test_an_activity_is_enabled_by_the_last_one_it_waits_for():
    log = EventLog(
        (
            Activity("1", "a", 10, start=0),
            Activity("1", "b", 30, start=12),
            Activity("1", "c", 25, start=15),
            Activity("1", "d", 50, start=40),
        )
    )
    assert enabled_times(log, {frozenset("bc")}) == [None, 10, 10, 30]


def test_a_start_is_estimated_from_the_case_and_the_resource():
    at = MONDAY + 9 * HOUR
    log = EventLog(
        (
            # The first work of ann's day: nothing shows when it began
            Activity("1", "a", at + 100, resource="ann"),
            # ann was free at 100
            Activity("2", "a", at + 160, resource="ann"),
            # Enabled at 100, and bob was free from the start
            Activity("1", "b", at + 300, resource="bob"),
            # Enabled at 160, but bob was busy until 300
            Activity("2", "b", at + 380, resource="bob"),
        )
    )
    found, unknown = estimate_starts(log, set())
    starts = {(e.case, e.name): e.start - at for e in found.activities}
    assert starts == {
        ("1", "a"): 100,
        ("2", "a"): 100,
        ("1", "b"): 100,
        ("2", "b"): 300,
    }
    assert [found.activities[place].case for place in unknown] == ["1"]
    assert {found.activities[place].name for place in unknown} == {"a"}


def test_an_activity_with_no_known_start_takes_the_median_of_the_others():
    log = EventLog(
        (
            Activity("1", "a", MONDAY + 100, start=MONDAY + 100),
            Activity("1", "b", MONDAY + 180, start=MONDAY + 100),
        )
    )
    found = measure_services(log, Pools({}, {}), frozenset({0}))
    assert found.times["a"].settings == {"dist": "constant", "value": 80}
    assert found.times["a"].count == 0 and "assumed" in found.times["a"].note


def test_a_weekend_in_which_the_clocks_change_is_taken_off_by_the_clocks():
    # Daylight saving time begins in Sydney on Sunday 4 October 2026
    zone = ZoneInfo("Australia/Sydney")
    start = datetime(2026, 10, 2, 16, tzinfo=zone).timestamp()
    end = datetime(2026, 10, 5, 10, tzinfo=zone).timestamp()
    log = EventLog((Activity("1", "A", end, start=start, resource="ann"),), zone)
    # 16:00 to 17:00 on Friday, and 09:00 to 10:00 on Monday
    assert measure_services(log, pools_of(OFFICE)).times["A"].mean == 2 * HOUR


def test_a_histogram_of_one_value_is_a_constant():
    values = [90.0] * 30
    found = chosen_times(fit_values(values, candidates=["empirical"]), values)
    assert found.settings == {"dist": "constant", "value": 90}
