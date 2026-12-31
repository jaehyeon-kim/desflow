"""`discover`: a known blueprint is found again from the records of its own run."""

import math
import random
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
import yaml
from mining_shop import shop_log
from test_mining_miner import log_of
from test_mining_numbers import MONDAY, OFFICE

from desflow.mining import Activity, EventLog
from desflow.mining.blueprint import simulate
from desflow.mining.discover import discover
from desflow.mining.miner import discover_order
from desflow.mining.pools import Pool, Pools
from desflow.mining.report import report
from desflow.mining.rules import branch_rules, case_attributes
from desflow.mining.waits import CAUSES, measure_waits
from desflow.mining.week import ALWAYS


@pytest.fixture(scope="module")
def shop():
    return shop_log()


@pytest.fixture(scope="module")
def found(shop):
    return discover(shop, source="shop.csv")


def test_the_order_is_found_again(found):
    assert str(found.order.tree) == (
        "seq(Receive, par(Check, Credit), xor(Call, tau), loop(Pack, Fix), Ship)"
    )
    assert found.order.misfits == 0


def test_a_share_is_within_three_standard_errors(found):
    weights = found.blueprint["tasks"]["pack"]["next"]["weights"]
    count = sum(weights.values())
    assert abs(weights["fix"] / count - 0.1) < 3 * math.sqrt(0.1 * 0.9 / count)


@pytest.mark.parametrize(
    "activity, mean, std",
    [
        ("Receive", 300, 300),
        ("Check", 400, 200),
        ("Credit", 240, 240),
        ("Pack", 500, 200),
    ],
)
def test_a_service_time_is_within_three_standard_errors(found, activity, mean, std):
    times = found.services.times[activity]
    assert abs(times.mean - mean) < 3 * std / math.sqrt(times.count)


def test_the_pools_and_their_hours(found):
    members = {name: pool.members for name, pool in found.pools.pools.items()}
    assert sorted(map(len, members.values())) == [2, 3]
    clerks = found.pools.pools[found.pools.of["Check"]]
    assert clerks.open_hours == OFFICE and max(clerks.capacity) == 3
    assert found.pools.of["Receive"] == found.pools.of["Check"]
    assert "Credit" not in found.pools.of


def test_cases_arrive_in_the_open_hours(found):
    rates = found.arrivals.rates
    assert {hour for hour, rate in enumerate(rates) if rate > 0} == OFFICE
    # 160 open hours of 7.5 cases
    assert max(rates) == pytest.approx(7.5, abs=3 * math.sqrt(7.5 / 160))


def test_an_attribute_decides_the_branch_and_who_is_served_first(found):
    assert set(found.attributes.shares) == {"tier"}
    tasks = found.blueprint["tasks"]
    assert tasks["together"]["next"] == {
        "when": [{"condition": "attr.tier != 'basic'", "task": "call"}],
        "default": "delay_pack",
    }
    pool = found.pools.of["Receive"]
    assert found.blueprint["resources"][pool]["queue"] == "priority"
    priority = found.waits.priorities[pool]
    assert priority.level("Receive", "gold") < priority.level("Receive", "basic")
    assert priority.level("Check", "gold") == priority.level("Check", "basic")


def test_an_unexplained_wait_becomes_a_delay(found):
    assert set(found.waits.delays) == {"Pack"}
    # Shorter than the two hours, because a busy pool hides the ends of a delay
    assert 5400 < found.waits.delays["Pack"].mean < 7500
    task = found.blueprint["tasks"]["delay_pack"]
    assert task == {"service": "delay_pack", "payload": None, "next": "pack"}


def test_a_delay_before_an_activity_that_is_not_in_the_tree():
    # C comes in one case of a hundred, always late, and only in cases that do not fit
    activities = []
    for case in range(1010):
        time = MONDAY + case * 600
        for name in "AB" if case % 100 else "BCA":
            start = time + (1200 if name == "C" else 0)
            time = start + random.Random(f"{case}{name}").uniform(30, 90)
            who = {"A": "x", "B": "y", "C": "z"}[name]
            activities.append(Activity(str(case), name, time, start, resource=who))
    found = discover(EventLog(tuple(activities)), run=False)
    assert found.order.lost == ("C",) and found.waits.delays == {}


def test_the_run_is_close_to_the_log(found):
    measures = {each.name: each for each in found.comparison.measures}
    cycle = measures["cycle_time"]
    assert cycle.distance < 3 * cycle.noise
    assert (
        measures["arrivals_by_hour"].distance < 2 * measures["arrivals_by_hour"].noise
    )


def test_the_report_names_what_was_found(found):
    text = report(found)
    for part in (
        "## Order of Activities",
        "Mon-Fri 09:00-17:00",
        "delay before Pack",
        "`attr.tier != 'basic'`",
        "does not serve in the order of arrival",
        "## Log Against a Run",
    ):
        assert part in text
    assert "from shop.csv" in found.text


def test_every_line_of_the_blueprint_is_short(found):
    assert max(map(len, found.text.splitlines())) <= 88


def test_a_log_with_end_times_only(shop):
    found = discover(shop.reduced(starts=False, enabled=False))
    assert str(found.order.tree) == (
        "seq(Receive, par(Check, Credit), xor(Call, tau), loop(Pack, Fix), Ship)"
    )
    count = len(shop.activities)
    assert f"{count} of {count} start times are missing" in found.notes[0]
    assert "name their column with `--start`" in found.notes[0]
    # No resource is needed, so the time since the step before it is its own
    assert found.services.times["Credit"].mean == pytest.approx(240, rel=0.1)
    # The start of the first work of a day is not known, so it is not measured
    receive = found.services.times["Receive"]
    assert receive.count < found.order.cases
    # It holds the time in which nobody arrived, and the report says so
    assert "the estimated time of Receive includes the time" in " ".join(found.notes)


def test_a_log_with_ends_and_no_resources():
    log = log_of(["abc"] * 30 + ["ac"] * 10)
    found = discover(log)
    assert found.pools.pools == {} and "resources" not in yaml.safe_load(found.text)
    assert "includes the time the case waited" in " ".join(found.notes)
    assert "name its column with `--resource`" in " ".join(found.notes)


def test_a_log_with_one_case_shows_no_arrivals():
    log = EventLog((Activity("1", "a", MONDAY + 60, start=MONDAY),))
    with pytest.raises(ValueError, match="one case, .* how often .* with --case"):
        discover(log)


@pytest.mark.parametrize("hours", [1, 24])
def test_two_cases_whole_hours_apart(hours):
    log = EventLog(
        tuple(
            Activity(str(n), "a", at + 60, start=at)
            for n, at in enumerate((MONDAY, MONDAY + hours * 3600))
        )
    )
    assert discover(log).comparison is not None


def test_a_blueprint_that_cannot_run_is_still_written():
    never = datetime(9999, 12, 31, tzinfo=timezone.utc).timestamp()
    ends = [MONDAY + 300, MONDAY + 2100, MONDAY + 3300, never]
    starts = [MONDAY, MONDAY + 1800, MONDAY + 3000, MONDAY]
    log = EventLog(
        tuple(
            Activity(str(n), "a", end, start=start)
            for n, (start, end) in enumerate(zip(starts, ends, strict=True))
        )
    )
    found = discover(log)
    assert found.comparison is None and yaml.safe_load(found.text)["tasks"]
    assert "The blueprint was not run" in report(found)


def test_a_log_with_no_activity_is_refused():
    with pytest.raises(ValueError, match="no activity"):
        discover(EventLog(()))


def one_unit(hours=ALWAYS):
    pool = Pool("ann", ("ann",), {"ann": 1}, {"ann": hours})
    return Pools({"ann": pool}, {"A": "ann", "B": "ann"})


def act(case, name, enabled, start, end, **data):
    base = MONDAY + 9 * 3600
    return Activity(
        case, name, base + end, start=base + start, enabled=base + enabled,
        resource="ann", data=data,
    )  # fmt: skip


NONE = dict.fromkeys(CAUSES, 0)


def test_a_wait_is_split_by_its_cause():
    log = EventLog(
        (
            act("1", "A", 0, 0, 100),
            # Waits 100 seconds while ann works on case 1
            act("2", "A", 0, 100, 150),
            # Starts 50 seconds after ann was free
            act("3", "B", 150, 200, 300),
            # Overtaken by case 5, then served
            act("4", "B", 200, 400, 500),
            act("5", "A", 250, 300, 400),
        )
    )
    causes = measure_waits(log, one_unit(), frozenset()).causes
    assert causes["A"] == {**NONE, "busy": 150}
    assert causes["B"] == {**NONE, "busy": 100, "priority": 100, "unexplained": 50}


def test_a_wait_through_the_night_is_closed():
    evening, morning = 7.5 * 3600, 24 * 3600
    log = EventLog(
        (act("1", "A", 0, 0, 60), act("2", "A", evening, morning, morning + 60))
    )
    causes = measure_waits(log, one_unit(OFFICE), frozenset()).causes["A"]
    # From 16:30 to 17:00 ann was free
    assert causes == {**NONE, "closed": 16 * 3600, "unexplained": 1800}


def cases(pairs):
    """Cases with an attribute, each with the activities of its trace."""
    found = []
    for number, (trace, data) in enumerate(pairs):
        found += [
            Activity(str(number), name, number * 100.0 + place, data=data)
            for place, name in enumerate(trace)
        ]
    return EventLog(tuple(found))


def rules_of(log):
    tree = discover_order(log).tree
    return [
        rule
        for rules in branch_rules(tree, log, case_attributes(log)).values()
        for rule in rules
    ]


def test_a_rule_keeps_the_shares_that_an_attribute_does_not_decide():
    log = cases(
        [("ab", {"kind": "x"})] * 60
        + [("ab", {"kind": "y"})] * 20
        + [("ac", {"kind": "y"})] * 60
    )
    first, default = rules_of(log)
    assert first.condition == "attr.kind == 'x'" and list(first.counts.values()) == [60]
    assert default.condition == "" and sorted(default.counts.values()) == [20, 60]


def test_an_attribute_that_decides_nothing_gives_no_rule():
    pairs = [(trace, {"kind": kind}) for trace in ("ab", "ac") for kind in "xy"] * 30
    assert rules_of(cases(pairs)) == []


def test_which_columns_are_case_attributes():
    log = cases(
        [
            ("ab", {"kind": "xy"[n % 2], "same": 1, "id": n, "class": n % 2})
            for n in range(40)
        ]
    )
    changed = EventLog(
        (*log.activities, Activity("0", "c", 5, data={"kind": "x", "id": 0}))
    )
    found = case_attributes(changed)
    # `same` never differs, and `class` is not a name an expression can read
    assert found.shares == {"kind": {"x": 20, "y": 20}} and found.others == ("id",)
    assert found.unreadable == ("class",)


def test_a_rule_in_a_rework_part_is_learned_from_the_cases_that_reached_it():
    # Kind y is done again more often, and a rework is tested as often for both kinds
    rng = random.Random(3)
    pairs = []
    for number in range(1000):
        kind, trace = "xy"[number % 2], "p"
        while rng.random() < (0.1 if kind == "x" else 0.7):
            trace += "ft"[: 1 + (rng.random() < 0.6)] + "p"
        pairs.append((trace + "s", {"kind": kind}))
    assert rules_of(cases(pairs)) == []


def in_turn(count, gap, seed=2):
    """One worker who takes some seconds between two pieces of work, and is often busy."""
    rng = random.Random(seed)
    found, at, free = [], 0.0, 0.0
    for number in range(count):
        at += rng.expovariate(1 / 115)
        start = max(at + 1, free + gap)
        free = start + rng.uniform(80, 115)
        case = str(number)
        found += [
            Activity(case, "Order", MONDAY + at + 1, start=MONDAY + at),
            Activity(case, "Pack", MONDAY + free, start=MONDAY + start, resource="ann"),
        ]
    return EventLog(tuple(found))


def test_a_short_gap_between_two_pieces_of_work_is_no_long_delay():
    found = discover(in_turn(3000, gap=1), run=False)
    assert found.waits.causes["Pack"]["busy"] > 100 * 3000
    assert found.waits.delays == {}


def test_an_activity_that_takes_no_time_can_need_a_resource():
    log = EventLog(
        tuple(
            each
            for n in range(60)
            for each in (
                Activity(str(n), "Pick", n * 600 + 300, start=n * 600, resource="ann"),
                Activity(
                    str(n), "Sign", n * 600 + 300, start=n * 600 + 300, resource="bob"
                ),
            )
        )
    )
    found = discover(log)
    assert found.blueprint["tasks"]["sign"]["service_time"] == 0
    assert found.comparison is not None


def test_an_activity_served_the_moment_the_one_before_it_ends_has_priority():
    # Each case takes two steps with one clerk, who goes on with the case in hand
    found, free = [], 0.0
    rng = random.Random(5)
    for number in range(300):
        ready, start = number * 185.0, max(number * 185.0, free)
        middle = start + rng.uniform(50, 130)
        free = middle + rng.uniform(50, 130)
        case = str(number)
        found += [
            Activity(case, "A", middle, start=start, enabled=ready, resource="ann"),
            Activity(case, "B", free, start=middle, enabled=middle, resource="ann"),
        ]
    priority = measure_waits(EventLog(tuple(found)), one_unit(), frozenset()).priorities
    assert priority["ann"].level("B") < priority["ann"].level("A")


@pytest.mark.parametrize("name", ["activity", "resource"])
def test_an_attribute_does_not_replace_a_field_of_the_payload(name):
    pairs = [("ab", {name: "x"}), ("ac", {name: "y"})] * 30
    found = discover(cases(pairs))
    order = next(each for each in found.comparison.measures if each.name == "order")
    assert name in found.blueprint["arrivals"]["cases"]["attributes"]
    assert order.distance < 0.5


def test_the_name_of_an_activity_is_not_read_as_a_variable():
    trace = [("${HOME}", {}), ("$${b}", {})]
    log = EventLog(
        tuple(
            Activity(str(n), name, n * 100.0 + at)
            for n in range(20)
            for at, (name, _) in enumerate(trace)
        )
    )
    found = discover(log)
    names = {each.name for each in simulate(found.text, timezone.utc, 1).activities}
    assert names == {"${HOME}", "$${b}"}


@pytest.mark.parametrize(
    "zone, monday",
    [("Australia/Sydney", (2026, 3, 23)), ("Europe/London", (2026, 3, 16))],
)
def test_the_opening_hours_stay_when_the_clocks_change(zone, monday):
    there = ZoneInfo(zone)
    rng = random.Random(1)
    found = []
    for day in range(28):
        if day % 7 < 5:
            date = datetime(*monday) + timedelta(days=day)
            at = date.replace(hour=9, tzinfo=there).timestamp()
            closes = at + 8 * 3600
            while (at := at + rng.expovariate(1 / 600)) < closes:
                case = str(len(found))
                found.append(Activity(case, "A", at + 60, start=at, resource="ann"))
    model = discover(EventLog(tuple(found), zone=there), run=False)
    run = simulate(model.text, there, 1)
    hours = {datetime.fromtimestamp(each.start, there).hour for each in run.activities}
    assert hours == set(range(9, 17))


def test_the_report_says_what_was_left_out_and_what_was_copied():
    log = cases([("ab", {"kind": "x", "Full Name": "p"})] * 20
                + [("ac", {"kind": "y", "Full Name": "q"})] * 20)  # fmt: skip
    log = replace(log, left_out={"without an end time": 10})
    text = report(discover(log, run=False, payloads=False))
    assert "Not used from the log: 10 without an end time." in text
    assert "| Full Name | not in the blueprint, because" in text
    assert "every value of kind, with its count" in text
    text = report(discover(log, run=False))
    assert "| every case | Full Name | personal, as labels | person_1 50.0%" in text
    assert "the values of kind, each of which 5 or more cases have" in text
    assert "the shares of the people in Full Name, with labels in the place" in text


def test_cases_that_arrive_together():
    log = EventLog(tuple(Activity(str(n), "A", 60.0 + n, start=0.0) for n in range(50)))
    text = report(discover(log, run=False))
    assert "All 50 cases arrived at the same moment." in text
    other = EventLog((*log.activities, Activity("0", "c", 5, data={"kind": "y"})))
    assert "kind" not in case_attributes(other).shares


def test_a_kind_is_served_last_only_when_others_overtake_it():
    from desflow.mining.waits import _levels

    # x and y go before a, and only x is seen beside b. Nothing says that b goes before a
    met = {
        ("x", "a"): 20,
        ("y", "a"): 20,
        ("x", "b"): 20,
        ("y", "b"): 5,
        ("a", "b"): 90,
    }
    won = {
        ("x", "a"): 20,
        ("y", "a"): 20,
        ("x", "b"): 20,
        ("y", "b"): 5,
        ("a", "b"): 45,
    }
    assert _levels(met, won) == {"x": 0, "y": 0, "a": 1, "b": 1}
    # A chain has a level for each, also when the ends never met
    chain = {("a", "b"): 20, ("b", "c"): 20}
    assert _levels(chain, chain) == {"a": 0, "b": 1, "c": 2}
    circle = {("a", "b"): 20, ("b", "c"): 20, ("c", "a"): 20}
    assert _levels(circle, circle) is None


def test_a_choice_that_one_case_reaches_many_times_gives_no_rule():
    activities, moment = [], 0.0
    for case in range(40):
        rounds = 12 if case == 0 else 0
        steps = [
            "Start",
            *(s for n in range(rounds) for s in ("Test", "AB"[n % 2])),
            "Test",
            "End",
        ]
        for step in steps:
            moment += 60
            activities.append(
                Activity(
                    str(case), step, moment, start=moment - 30, data={"size": case % 7}
                )
            )
    found = discover(EventLog(tuple(activities)), run=False)
    assert "Test" in found.text
    assert "condition" not in found.text
