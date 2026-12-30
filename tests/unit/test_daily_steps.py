"""Scenario steps at a time of day: when they apply, in the three APIs."""

import logging
from datetime import date, datetime, time, timedelta, timezone
from itertools import takewhile
from zoneinfo import ZoneInfo

import pytest

from desflow import DynamicRealtimeEnvironment, SimulationContext, run_scenario
from desflow.blueprint import BlueprintError
from desflow.builder.context import parts_of
from desflow.builder.daily import checked_daily, checked_days, due_steps, instant
from desflow.builder.scenario import check_step
from tests.conformance.harness import run_builder

SYDNEY = ZoneInfo("Australia/Sydney")
HOUR = 3600.0


def written_out(start, days, clock, names):
    """The moments of a daily step, found by looking at every minute of the days."""
    zero = start.astimezone(timezone.utc)
    found = []
    for n in range(days):
        day = (start.replace(tzinfo=None) + timedelta(days=n)).date()
        if day.strftime("%a").lower() not in names:
            continue
        # The first minute of the day at which the clocks show the time or a later one
        for minute in range(26 * 60):
            moment = datetime.combine(day, time(), tzinfo=start.tzinfo).astimezone(
                timezone.utc
            ) + timedelta(minutes=minute)
            local = moment.astimezone(start.tzinfo)
            if local.date() == day and local.time() >= clock:
                found.append((moment - zero).total_seconds())
                break
    return found


@pytest.mark.parametrize(
    "start",
    [
        datetime(2026, 3, 30, tzinfo=SYDNEY),  # the clocks go back on 5 April
        datetime(2026, 9, 28, tzinfo=SYDNEY),  # and forward on 4 October
        datetime(2026, 3, 2, tzinfo=timezone.utc),
        datetime(2026, 3, 2, tzinfo=timezone(timedelta(hours=5, minutes=30))),
    ],
)
@pytest.mark.parametrize("clock", ["08:00", "02:30", "02:00", "00:00", "23:59"])
@pytest.mark.parametrize("days", [None, "mon-fri", ["sat", "sun"], "sat-mon"])
def test_daily_steps_are_those_of_a_written_list(start, clock, days):
    step = {"daily": clock, "path": "a", "value": 1}
    step = check_step(step if days is None else {**step, "days": days})
    zone = start.tzinfo
    due = takewhile(
        lambda each: each[0] < 14 * 24 * HOUR, due_steps([step], 0.0, start, zone)
    )
    expected = written_out(
        start,
        15,
        time.fromisoformat(clock),
        step.get("days") or checked_days("mon-sun"),
    )
    assert [at for at, _, _ in due] == [at for at in expected if at < 14 * 24 * HOUR]


def test_a_time_that_the_clocks_skip_is_the_first_moment_after_the_gap():
    moment = instant(date(2026, 10, 4), time(2, 30), SYDNEY)
    assert moment.astimezone(SYDNEY).time() == time(3, 0)


def test_a_time_that_the_clocks_show_twice_is_the_first():
    moment = instant(date(2026, 4, 5), time(2, 30), SYDNEY)
    assert moment == datetime(2026, 4, 4, 15, 30, tzinfo=timezone.utc)


def test_steps_of_one_time_keep_the_order_in_which_they_are_written():
    steps = [
        check_step({"daily": "08:00", "path": "a", "value": 1}),
        check_step({"at": "8 h", "path": "a", "value": 2}),
        check_step({"daily": "08:00", "path": "a", "value": 3}),
    ]
    start = datetime(2026, 3, 2, tzinfo=timezone.utc)
    due = due_steps(steps, 0.0, start, timezone.utc)
    assert [next(due)[1] for _ in range(5)] == [0, 1, 2, 0, 2]


@pytest.mark.parametrize(
    "given,found", [("8:00", "08:00"), ("17:00", "17:00"), ("23:59:30", "23:59:30")]
)
def test_a_time_of_day_is_text(given, found):
    assert checked_daily(given) == found


@pytest.mark.parametrize(
    "step,message",
    [
        ({"daily": 1020}, "in quotes"),
        ({"daily": "24:00"}, "from '00:00' to '23:59'"),
        ({"daily": "8am"}, "a time of day"),
        ({"daily": "08:00", "at": 3}, "at or daily, not both"),
        ({"at": 3, "days": "mon"}, "days go with daily"),
        ({"daily": "08:00", "days": "mon-fry"}, "did you mean 'fri'"),
        ({"daily": "08:00", "days": []}, "from mon to sun"),
        ({}, "at, or daily"),
    ],
)
def test_a_wrong_time_is_refused(step, message):
    with pytest.raises(ValueError, match=message):
        check_step({"path": "a", "value": 1, **step})


BLUEPRINT = """
simulation:
  sim_id: Shop
  factor: 0
  random_seed: 1
  logical_start_time: "2026-03-30T00:00:00"
  timezone: Australia/Sydney
  initial_time: {initial}
resources:
  clerks: {{current_cap: 0, max_cap: 3}}
arrivals:
  orders: {{gap: 2 h, spawn: approve}}
tasks:
  approve: {{resource: clerks, service_time: 30 min, payload: {{event_type: approved}}}}
scenario:
{steps}
run: {{until: {until}, drain: {drain}}}
"""
DAILY = """
  - {daily: "08:00", days: mon-fri, path: Shop.resources.clerks.current_cap, value: 3}
  - {daily: "17:00", days: mon-fri, path: Shop.resources.clerks.current_cap, value: 0}
"""


def load(tmp_path, steps=DAILY, initial=0, until="10 days", drain="false"):
    path = tmp_path / "shop.yaml"
    path.write_text(
        BLUEPRINT.format(steps=steps, initial=initial, until=until, drain=drain)
    )
    return SimulationContext.from_yaml(path)


def changes_of(app, **run):
    found = []
    app.on_change.append(
        lambda change: (
            found.append((change.at, change.new))
            if change.path.endswith("clerks.current_cap")
            else None
        )
    )
    app.run(**run)
    return found


def expected_changes(initial, until):
    start = datetime(2026, 3, 30, tzinfo=SYDNEY)
    week = checked_days("mon-fri")
    opens = [(at, 3) for at in written_out(start, 20, time(8), week)]
    closes = [(at, 0) for at in written_out(start, 20, time(17), week)]
    return sorted(each for each in opens + closes if initial <= each[0] < until)


@pytest.mark.parametrize("initial", [0, 30 * HOUR])
def test_the_three_apis_apply_the_steps_at_the_same_times(tmp_path, initial):
    until = 10 * 24 * HOUR
    expected = expected_changes(initial, until)
    assert len(expected) > 10
    assert changes_of(load(tmp_path, initial=initial)) == expected

    app = SimulationContext(
        sim_id="Shop",
        factor=0,
        random_seed=1,
        logical_start_time=datetime(2026, 3, 30),
        timezone="Australia/Sydney",
        initial_time=initial,
    )
    app.add_resource("clerks", current_cap=0, max_cap=3)
    path = "Shop.resources.clerks.current_cap"
    app.add_step(daily="08:00", days="mon-fri", path=path, value=3)
    app.add_step(daily="17:00", days="mon-fri", path=path, value=0)
    assert changes_of(app, until=until) == expected

    env = DynamicRealtimeEnvironment(
        factor=0,
        logical_start_time=datetime(2026, 3, 30),
        timezone="Australia/Sydney",
        initial_time=initial,
    )
    env.registry.register_sim_parameter(app.compile_parameters())
    found = []
    env.registry.on_change.append(lambda c: found.append((c.at, c.new)))
    steps = [
        {"daily": "08:00", "days": "mon-fri", "path": path, "value": 3},
        {"daily": "17:00", "days": "mon-fri", "path": path, "value": 0},
    ]
    env.process(run_scenario(env, steps, until=until))
    env.run(until=until)
    env.teardown()
    assert found == expected


def test_a_pool_that_is_closed_at_until_opens_in_the_drain(tmp_path):
    # Until Saturday noon: the work of the weekend waits for Monday morning
    app = load(tmp_path, until="132 h", drain="true")
    app.run()
    assert parts_of(app).run.in_system == 0
    # Monday is 6 April, after the clocks went back an hour
    assert app.env.now > 7 * 24 * HOUR + 9 * HOUR


def test_a_step_does_not_start_the_arrivals_again_in_a_drain(tmp_path):
    steps = DAILY + '  - {daily: "09:00", activate: orders}\n'
    path = tmp_path / "shop.yaml"
    load(tmp_path, steps=steps, until="132 h", drain="true")
    # Often enough that an order would come before the drain ends
    path.write_text(path.read_text().replace("gap: 2 h", "gap: 10 min"))
    app = SimulationContext.from_yaml(path)
    records = run_builder(app, None)
    assert parts_of(app).run.in_system == 0
    queued = [
        one["sim_ts"]
        for one in records
        if one["stream_type"] == "event" and one["value"].get("status") == "queued"
    ]
    assert queued and max(queued) <= 132 * HOUR < app.env.now


def test_a_drain_that_no_step_helps_ends_with_a_warning(tmp_path, caplog):
    steps = """
  - {daily: "12:00", record: {note: noon}}
"""
    app = load(tmp_path, steps=steps, until="1 day", drain="true")
    with caplog.at_level(logging.WARNING):
        app.run()
    assert "the drain ended with" in caplog.text
    assert 8 * 24 * HOUR <= app.env.now <= 10 * 24 * HOUR


def test_a_drain_with_a_limit_ends_at_the_limit(tmp_path):
    app = load(tmp_path, until="1 day", drain="{limit: 2 h}")
    app.run()
    assert app.env.now == 26 * HOUR


def test_a_model_without_a_start_time_is_refused(tmp_path):
    path = tmp_path / "shop.yaml"
    text = BLUEPRINT.format(steps=DAILY, initial=0, until="1 day", drain="false")
    path.write_text(text.replace('  logical_start_time: "2026-03-30T00:00:00"\n', ""))
    with pytest.raises(BlueprintError, match="logical_start_time"):
        SimulationContext.from_yaml(path)
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_step(daily="08:00", record={"a": 1})
    with pytest.raises(ValueError, match="logical_start_time"):
        app.run(until=10)


def test_a_run_without_an_end_is_refused():
    app = SimulationContext("Shop", factor=0, logical_start_time=datetime(2026, 3, 30))
    app.add_step(daily="08:00", record={"a": 1})
    with pytest.raises(ValueError, match="needs an until"):
        app.run()


def test_a_number_as_the_time_names_its_line(tmp_path):
    steps = "  - {daily: 17:00, record: {a: 1}}\n"
    with pytest.raises(BlueprintError, match="in quotes"):
        load(tmp_path, steps=steps)


def test_a_value_that_the_registry_refuses_is_found_at_load(tmp_path):
    steps = DAILY.replace("value: 3", "value: many")
    with pytest.raises(BlueprintError, match="many"):
        load(tmp_path, steps=steps)


def test_a_pool_that_starts_with_another_value_than_its_last_step_warns(
    tmp_path, caplog
):
    with caplog.at_level(logging.WARNING):
        load(tmp_path).run()
    assert "last daily step" not in caplog.text
    with caplog.at_level(logging.WARNING):
        # At noon on Tuesday the pool would be open
        load(tmp_path, initial=36 * HOUR).run()
    assert (
        "starts the run at 0, and its last daily step before the start, at 08:00 on mon"
        in caplog.text
    )


def test_explain_reads_the_parts_between_daily_steps(tmp_path):
    daily = load(tmp_path, until="3 days").analyze()
    listed = "".join(
        f"  - {{at: {day * 24 + hour} h, path: Shop.resources.clerks.current_cap, "
        f"value: {value}}}\n"
        for day in range(3)
        for hour, value in ((8, 3), (17, 0))
    )
    other = load(tmp_path, steps=listed, until="3 days").analyze()
    assert daily.intervals and daily.intervals == other.intervals


def test_steps_in_an_hour_that_the_clocks_skip_keep_the_order_of_the_day():
    """On 4 October both apply at the first moment after the gap; the pool that opens at
    03:00 has to be open after it, though its step is written first."""
    steps = [
        check_step({"daily": "03:00", "path": "a", "value": "open"}),
        check_step({"daily": "02:30", "path": "a", "value": "closed"}),
    ]
    start = datetime(2026, 10, 3, tzinfo=SYDNEY)
    due = takewhile(
        lambda each: each[0] < 72 * HOUR, due_steps(steps, 0.0, start, SYDNEY)
    )
    assert [step["value"] for _at, _index, step in due] == ["closed", "open"] * 3


def test_an_incident_does_not_keep_a_drain_going(tmp_path, caplog):
    """The drain ends after a week in which no entity moved, with an incident going on
    most of the time."""
    steps = """
  - {daily: "12:00", record: {note: noon}}
services: {idle: {dist: constant, value: 1}}
incidents:
  slow:
    targets: [Shop.service.idle]
    every: {dist: exponential, mean: 1 h}
    lasts: {dist: exponential, mean: 12 h}
    factor: 5
"""
    app = load(tmp_path, steps=steps, until="1 day", drain="true")
    with caplog.at_level(logging.WARNING):
        app.run()
    assert "the drain ended with" in caplog.text
    assert 8 * 24 * HOUR <= app.env.now <= 10 * 24 * HOUR


def test_a_drain_goes_on_while_moves_take_no_time(tmp_path):
    """Three pools open for an hour on Wednesday, Tuesday and Monday, and the task at
    each takes no time, so the clock and the entities in the model do not show a move."""
    steps = "".join(
        f"""
  - {{daily: "08:00", days: {day}, path: Shop.resources.{pool}.current_cap, value: 1}}
  - {{daily: "09:00", days: {day}, path: Shop.resources.{pool}.current_cap, value: 0}}"""
        for pool, day in (("a", "wed"), ("b", "tue"), ("c", "mon"))
    )
    path = tmp_path / "chain.yaml"
    path.write_text(f"""
simulation: {{sim_id: Shop, factor: 0, logical_start_time: "2026-03-02T00:00:00"}}
resources: {{a: {{current_cap: 0, max_cap: 1}}, b: {{current_cap: 0, max_cap: 1}}, c: {{current_cap: 0, max_cap: 1}}}}
arrivals: {{x: {{dist: constant, value: 60, max_events: 1, spawn: one}}}}
tasks:
  one: {{resource: a, service_time: 0, next: two, payload: {{a: 1}}}}
  two: {{resource: b, service_time: 0, next: three, payload: {{a: 1}}}}
  three: {{resource: c, service_time: 0, payload: {{a: 1}}}}
scenario:{steps}
run: {{until: 1 day, drain: true}}
""")
    app = SimulationContext.from_yaml(path)
    app.run()
    assert parts_of(app).run.in_system == 0
    assert app.env.now == (14 * 24 + 8) * HOUR


def first_value_warnings(caplog, hour, steps, active=True):
    caplog.clear()
    app = SimulationContext(
        "Shop", factor=0, logical_start_time=datetime(2026, 3, 2, hour)
    )
    app.add_resource("clerks", current_cap=3, max_cap=3)
    app.add_arrival("orders", dist="constant", value=600, spawn="go", active=active)
    app.task(name="go")(lambda n: {})
    for step in steps:
        app.add_step(**step)
    with caplog.at_level(logging.WARNING):
        app.run(until=24 * HOUR)
    return [r.message for r in caplog.records if "starts the run" in r.message]


def test_a_step_at_the_very_start_sets_the_first_value(caplog):
    path = "Shop.resources.clerks.current_cap"
    steps = [
        {"daily": "08:00", "path": path, "value": 3},
        {"daily": "17:00", "path": path, "value": 0},
    ]
    assert first_value_warnings(caplog, 8, steps) == []
    (message,) = first_value_warnings(caplog, 7, steps)
    assert "at 17:00, would have set 0" in message


def test_an_arrival_that_a_step_would_have_turned_off_is_named(caplog):
    steps = [
        {"daily": "08:00", "activate": "orders"},
        {"daily": "17:00", "deactivate": ["orders"]},
    ]
    (message,) = first_value_warnings(caplog, 0, steps)
    assert "arrival 'orders' starts the run on" in message and "17:00" in message
    assert first_value_warnings(caplog, 0, steps, active=False) == []
    assert first_value_warnings(caplog, 8, steps) == []
    begins = [*steps, {"at": 0, "deactivate": "orders"}]
    assert first_value_warnings(caplog, 0, begins) == []


def test_the_explanation_applies_steps_of_one_time_as_the_run_does(tmp_path):
    steps = """
  - {at: 8 h, path: Shop.resources.clerks.current_cap, value: 1}
  - {daily: "08:00", path: Shop.resources.clerks.current_cap, value: 3}
"""
    found = load(tmp_path, steps=steps, until="1 day").analyze()
    assert [each.loads[0].capacity for each in found.intervals][-1] == 3
    app = load(tmp_path, steps=steps, until="1 day")
    app.run()
    assert app.env.registry.get("Shop.resources.clerks.current_cap").value == 3


@pytest.mark.parametrize("segments", [[], [{}], [{"until": 60}, {}]])
def test_segments_that_do_not_end_the_run_need_an_until(segments):
    app = SimulationContext(
        sim_id="Shop", factor=0, logical_start_time=datetime(2026, 1, 1)
    )
    app.add_variable("open", 1)
    app.add_step(daily="09:00", path="Shop.variables.open", value=2)
    with pytest.raises(ValueError, match="daily needs an until"):
        app.run(segments=segments)
