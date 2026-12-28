"""`compare_logs` against results worked out by hand, and `desflow compare`."""

import json
import sys
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from typer.testing import CliRunner

from desflow.cli import app
from desflow.mining import Activity, EventLog, compare_logs
from desflow.mining.compare import _busy, _hours_of, _work_of

MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
HOUR = 3600.0


def log_of(*activities, zone=timezone.utc):
    """A log of (case, activity, start hour, end hour[, resource]), from a Monday."""
    return EventLog(
        tuple(
            Activity(
                str(case),
                name,
                MONDAY + end * HOUR,
                MONDAY + start * HOUR,
                resource=resource[0] if resource else None,
            )
            for case, name, start, end, *resource in activities
        ),
        zone,
    )


def in_order(*cases):
    """A log with one case for each text, whose letters are its activities."""
    return log_of(
        *(
            (number, name, number + place / 10, number + place / 10 + 0.05)
            for number, case in enumerate(cases)
            for place, name in enumerate(case)
        )
    )


def distances(first, second, **options):
    found = compare_logs(first, second, **options)
    return {
        (each.name, each.pool) if each.pool else each.name: each.distance
        for each in found.measures
    }


@pytest.mark.parametrize(
    "first, second, expected",
    [
        (["ab"], ["ac"], 0.75),
        (["ab", "ab"], ["ab", "ac"], 0.375),
        (["ab", "ab"], ["ab"], 0.0),
        (["ab"], ["cd"], 1.0),
    ],
)
def test_order_is_half_the_difference_of_the_shares(first, second, expected):
    assert distances(in_order(*first), in_order(*second))["order"] == expected


def test_the_rows_of_activities_that_start_together_can_have_any_order():
    rows = [("1", "c", 0, 0), ("1", "a", 0, 2), ("1", "b", 0, 1), ("1", "d", 2, 3)]
    swapped = [rows[0], rows[2], rows[1], rows[3]]
    assert distances(log_of(*rows), log_of(*swapped))["order"] == 0
    # What takes no time comes before the others, as in a run
    after = [("1", "c", 0, 0), ("1", "a", 1, 2), ("1", "b", 1.5, 2), ("1", "d", 2, 3)]
    assert distances(log_of(*rows), log_of(*after))["order"] == 0


@pytest.mark.parametrize(
    "first, second, expected",
    [([10, 20], [10, 40], 10.0), ([10, 20], [10, 20, 60], 15.0)],
)
def test_cycle_times_in_minutes(first, second, expected):
    logs = [
        log_of(*((n, "a", n, n + minutes / 60) for n, minutes in enumerate(each)))
        for each in (first, second)
    ]
    assert distances(*logs)["cycle_time"] == pytest.approx(expected)


def test_gaps_between_arrivals_in_minutes():
    logs = [
        log_of(*((hour, "a", hour, hour + 0.1) for hour in hours))
        for hours in ([0, 1, 2], [0, 1, 4])
    ]
    assert distances(*logs)["arrival_gaps"] == pytest.approx(60.0)


def test_one_case_has_no_gap_to_compare():
    found = compare_logs(in_order("ab"), in_order("ab", "ab"))
    row = {each.name: each for each in found.measures}["arrival_gaps"]
    assert row.distance is None and "only one case" in row.reason


def test_arrivals_by_hour_of_the_week():
    # Two weeks with two arrivals each Monday at 9, against one week with one. Both
    # cover Monday 9 to 10; the hours after are covered by both only on Monday
    first = log_of(
        *(
            (week * 10 + n, "a", week * 168 + 9 + n / 4, week * 168 + 9.9)
            for week in (0, 1)
            for n in (0, 1)
        )
    )
    second = log_of((1, "a", 9, 9.5))
    assert distances(first, second)["arrivals_by_hour"] == pytest.approx(1.0)


def test_busy_units_by_hour_of_the_week():
    # The second pool makes both logs cover 9:00 to 11:00
    logs = [
        log_of((1, "a", 9, end, "clerks"), (2, "b", 10, 11, "packers"))
        for end in (10.5, 10)
    ]
    found = distances(*logs)
    assert found["resource_use", "clerks"] == pytest.approx(0.25)
    assert found["resource_use", "packers"] == 0.0


def test_a_pause_is_no_work():
    paused = Activity(
        "1",
        "a",
        MONDAY + 2 * HOUR,
        MONDAY,
        resource="clerks",
        pauses=((MONDAY + 0.5 * HOUR, MONDAY + 1.5 * HOUR),),
    )
    whole = log_of((1, "a", 0, 2, "clerks"))
    found = distances(whole, EventLog((paused,)))
    assert found["resource_use", "clerks"] == pytest.approx(0.5)


def test_workers_are_compared_through_their_pools():
    real = log_of((1, "a", 9, 10, "Ann"), (2, "a", 9, 10, "Bob"))
    model = log_of((1, "a", 9, 10, "clerks"), (2, "a", 9, 10, "clerks"))
    without = compare_logs(real, model).measures[-1]
    assert without.distance is None and "pools of the workers" in without.reason
    pools = {"clerks": ["Ann", "Bob"]}
    assert distances(real, model, pools=pools)["resource_use", "clerks"] == 0.0


def test_a_worker_in_two_pools_is_refused():
    log = log_of((1, "a", 9, 10, "Ann"))
    with pytest.raises(ValueError, match="'Ann' is in two pools, 'x' and 'y'"):
        compare_logs(log, log, pools={"x": ["Ann"], "y": ["Ann"]})


def test_a_log_against_itself_is_identical():
    log = log_of(
        *(
            (case, name, case * 7.3 + place, case * 7.3 + place + 0.7 + case % 3, pool)
            for case in range(60)
            for place, (name, pool) in enumerate([("a", "x"), ("b", "y"), ("c", "x")])
        ),
        zone=ZoneInfo("Australia/Adelaide"),
    )
    found = compare_logs(log, log)
    assert [each.distance for each in found.measures] == [0.0] * 6
    # The log covers more than two weeks, so every row has its noise
    assert all(each.noise is not None for each in found.measures)


def test_a_short_log_has_no_noise_by_hour():
    # Nine days: each half covers the same hours of the week, and not a whole week
    log = log_of(*((n, "a", n * 24, n * 24 + 0.5, "x") for n in range(9)))
    noise = {each.name: each.noise for each in compare_logs(log, log).measures}
    assert noise["arrivals_by_hour"] is None and noise["resource_use"] is None
    assert noise["order"] == 0.0 and noise["cycle_time"] is not None


def test_hours_follow_the_clocks_of_the_zone():
    # 9:00 in Sydney on Fridays before and after its clocks went back on 5 April 2026
    zone = ZoneInfo("Australia/Sydney")

    def fridays(first):
        moments = [first + timedelta(weeks=week) for week in range(2)]
        return EventLog(
            tuple(
                Activity(str(n), "a", at.timestamp() + 600, at.timestamp())
                for n, at in enumerate(moments)
            ),
            zone,
        )

    summer = fridays(datetime(2026, 3, 6, 9, tzinfo=zone))
    winter = fridays(datetime(2026, 5, 8, 9, tzinfo=zone))
    assert distances(summer, winter)["arrivals_by_hour"] == 0.0


def test_a_log_without_starts_is_compared_by_its_ends():
    # By start, b comes first; by end, a does
    full = log_of((1, "a", 1, 2), (1, "b", 0, 3))
    ends = full.reduced(starts=False, enabled=False)
    found = compare_logs(ends, full)
    assert found.measures[0].distance == 0.0
    assert "start time" in found.notes[0]
    assert found.measures[-1].reason == "a log has activities without a start time"


def test_waiting_counts_only_when_both_logs_have_it():
    # The first activity could have started an hour before it did
    full = EventLog((Activity("1", "a", MONDAY + HOUR, MONDAY, MONDAY - HOUR),))
    found = compare_logs(full, full.reduced(starts=True, enabled=False))
    assert {each.name: each.distance for each in found.measures}["cycle_time"] == 0.0
    assert "could have started" in found.notes[0]


def test_a_pool_that_only_one_log_has_is_a_row():
    both = log_of((1, "a", 9, 10, "x"), (2, "b", 9, 10, "y"))
    found = distances(both, log_of((1, "a", 9, 10, "x")))
    assert found["resource_use", "y"] == 1.0 and found["resource_use", "x"] == 0.0


def test_cases_a_day():
    log = log_of(*((n, "a", n * 12, n * 12 + 1) for n in range(5)))
    assert compare_logs(log, log).log.per_day == 2.5


def test_the_hour_that_comes_twice_is_work():
    # Seven hours from midnight, in the night in which the clocks go back
    zone = ZoneInfo("Australia/Sydney")
    start = datetime(2026, 4, 5, tzinfo=zone).timestamp()
    work = Activity("1", "a", start + 7 * HOUR, start, resource="x")
    log = EventLog((work,), zone)
    assert sum(_busy(log, _work_of(log)["x"], _hours_of(log))) == pytest.approx(7)


def test_ignored_activities_are_left_out_of_both():
    found = distances(in_order("axb"), in_order("ab"), ignore=["x"])
    assert found["order"] == 0.0
    with pytest.raises(ValueError, match="the first log has no activity"):
        compare_logs(in_order("x"), in_order("a"), ignore=["x"])


ROWS = """case_id,activity,start_time,end_time,resource
1,pack,2026-03-02T09:00:00,2026-03-02T09:10:00,Ann
2,pack,2026-03-02T09:30:00,2026-03-02T09:50:00,Bob
"""


def test_the_command_prints_a_table_and_json(tmp_path):
    log = tmp_path / "log.csv"
    log.write_text(ROWS)
    pools = tmp_path / "pools.yaml"
    pools.write_text("clerks: [Ann, Bob]\n")
    run = CliRunner().invoke(app, ["compare", str(log), str(log)])
    assert run.exit_code == 0, run.output
    assert "log: 2 cases" in run.stdout and "cycle_time" in run.stdout
    run = CliRunner().invoke(
        app, ["compare", str(log), str(log), "--pools", str(pools), "--json"]
    )
    found = json.loads(run.stdout)
    assert found["cases"]["log"]["cases"] == 2
    assert {each["distance"] for each in found["measures"]} == {0.0}
    assert found["measures"][-1]["pool"] == "clerks"


def test_the_command_shows_as_many_fields_as_asked(tmp_path):
    log = tmp_path / "log.csv"
    names = [f"f{n}" for n in range(15)]
    lines = ROWS.splitlines()
    rows = [",".join([lines[0], *names])]
    rows += [",".join([line, *("ab"[n % 2] for n in range(15))]) for line in lines[1:]]
    log.write_text("\n".join(rows) + "\n")

    def shown(*options):
        run = CliRunner().invoke(app, ["compare", str(log), str(log), *options])
        assert run.exit_code == 0, run.output
        return run.stdout

    count = [shown(*each).count("\nfield ") for each in ([], ["--fields", "all"])]
    assert count == [10, 15] and "\nfield " not in shown("--fields", "none")
    found = json.loads(shown("--json"))["measures"]
    assert sum(1 for each in found if each.get("field")) == 15
    found = json.loads(shown("--json", "--fields", "none"))["measures"]
    assert not any(each.get("field") for each in found)


def test_a_log_with_fields_names_the_extra_it_needs(tmp_path, monkeypatch):
    log = tmp_path / "log.csv"
    rows = [
        f"{n},pack,2026-03-02T09:00:00,2026-03-02T09:10:00,Ann,{kind},{size}"
        for n, (kind, size) in enumerate([("a", "x"), ("b", "y")] * 100)
    ]
    log.write_text("\n".join([ROWS.splitlines()[0] + ",kind,size", *rows]) + "\n")
    for name in ("scipy", "scipy.stats"):
        monkeypatch.setitem(sys.modules, name, None)
    run = CliRunner().invoke(app, ["compare", str(log), str(log)])
    assert run.exit_code == 2 and "desflow[fit]" in run.stderr
    run = CliRunner().invoke(app, ["compare", str(log), str(log), "--fields", "none"])
    assert run.exit_code == 0 and "cycle_time" in run.stdout


@pytest.mark.parametrize(
    "options, message",
    [
        (["--timezone", "Mars/Olympus"], "no time zone 'Mars/Olympus'"),
        (["--case", "order"], "has no column order"),
        (["--ignore", "pack"], "no activity to compare"),
    ],
)
def test_the_command_refuses_a_wrong_option(tmp_path, options, message):
    log = tmp_path / "log.csv"
    log.write_text(ROWS)
    run = CliRunner().invoke(app, ["compare", str(log), str(log), *options])
    assert run.exit_code == 2 and message in run.stderr


def test_people_are_not_compared_with_pools():
    """Dee works alone, so the model names her pool after her. The shared name let every
    person be compared with a pool that has no such worker."""
    real = log_of(
        *((n, "a", n, n + 1, who) for n, who in enumerate(("Ann", "Bob", "Dee")))
    )
    model = log_of(
        *((n, "a", n, n + 1, who) for n, who in enumerate(("clerks", "clerks", "Dee")))
    )
    found = compare_logs(real, model).measures
    (row,) = [each for each in found if each.name == "resource_use"]
    assert row.distance is None and "give the pools" in row.reason
