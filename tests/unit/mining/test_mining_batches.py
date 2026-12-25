"""Activities that one resource does for several cases at once, found in a log."""

import random
from datetime import datetime, timezone

import pytest

from desflow.mining import Activity, EventLog
from desflow.mining.batches import (
    ABOUT,
    FREE,
    SIZE,
    TIMEOUT,
    batched_activities,
    group_batches,
)
from desflow.mining.blueprint import simulate, to_yaml
from desflow.mining.compare import compare_logs
from desflow.mining.discover import discover
from desflow.mining.measure import measure
from desflow.mining.report import measured_report, report

MONDAY = datetime(2026, 3, 2, tzinfo=timezone.utc).timestamp()
DAY = 86400.0


def bakery(batch, *, gap=60, service=100, days=2, wait=None, seed=42, extra=None):
    """The log of trays that are made, baked together by one oven, and packed."""
    bake = {
        "resource": "oven",
        "service": "bake",
        "batch": {**batch, "started": "service"},
        "payload": {"activity": "Bake", "resource": "oven"},
        "next": "pack",
    }
    if wait:
        bake["wait"] = {"condition": wait}
    blueprint = {
        "simulation": {
            "sim_id": "Bakery",
            "factor": 0,
            "logical_start_time": "2026-03-02T00:00:00",
        },
        "resources": {
            "cooks": {"current_cap": 3},
            "oven": {"current_cap": 1},
            "packers": {"current_cap": 2},
        },
        "services": {
            "make": {"dist": "gamma", "shape": 9, "scale": 5},
            "bake": {"dist": "gamma", "shape": 25, "scale": service / 25},
            "pack": {"dist": "exponential", "mean": 30},
        },
        "arrivals": {"trays": {"dist": "exponential", "mean": gap, "spawn": "make"}},
        "tasks": {
            "make": {
                "resource": "cooks",
                "service": "make",
                "payload": {"activity": "Make", "resource": "cooks"},
                "next": "bake",
            },
            "bake": bake,
            "pack": {
                "resource": "packers",
                "service": "pack",
                "payload": {"activity": "Pack", "resource": "packers"},
            },
        },
        "run": {"until": f"{days} days", "drain": True},
        **(extra or {}),
    }
    return blueprint, simulate(to_yaml(blueprint), timezone.utc, seed)


RULES = {
    # name: the settings, and the rule with its size and its timeout
    "size": ({"batch": {"size": 5}, "service": 200}, SIZE, 5, None),
    "timeout": ({"batch": {"size": 50, "timeout": 300}}, TIMEOUT, None, 300),
    "both": ({"batch": {"size": 5, "timeout": 240}}, TIMEOUT, 5, 240),
    "free": (
        {
            "batch": {"size": 60, "timeout": 0},
            "wait": "users.oven == 0",
            "service": 240,
        },
        FREE,
        None,
        0,
    ),
}


@pytest.fixture(scope="module", params=RULES)
def baked(request):
    settings, rule, size, timeout = RULES[request.param]
    _, log = bakery(**settings)
    return log, discover(log), rule, size, timeout


def test_the_rule_of_a_batch_is_found_again(baked):
    log, found, rule, size, timeout = baked
    assert batched_activities(log) == {"Bake"}
    batch = found.batches["Bake"]
    assert batch.rule == rule
    assert size is None or batch.size == size
    assert batch.timeout == (timeout and pytest.approx(timeout, abs=1))
    task = found.blueprint["tasks"]["bake"]
    assert task["batch"]["started"] == "service"
    assert ("wait" in task) == (rule == FREE)


def test_the_blueprint_with_a_batch_is_close_to_the_log(baked):
    log, found, rule, _, _ = baked
    # The oven is one unit, although it holds many trays
    assert found.blueprint["resources"]["oven"] == {"current_cap": 1, "max_cap": 1}
    rows = {each.title: each for each in found.comparison.measures}
    sizes = rows["batch_size Bake"]
    assert sizes.distance <= max(3 * sizes.noise, 0.35), found.comparison.text()
    # Every tray of the run left. A batch that is started by its size keeps the last ones
    left = found.comparison.simulated.cases
    assert not any("not finished" in each for each in found.notes) or rule == SIZE
    assert left == pytest.approx(len(log.cases()), rel=0.1)


def test_the_report_and_the_waits_name_the_batches(baked):
    _, found, rule, _, _ = baked
    text = report(found)
    assert "## Batches" in text and "| Bake | " in text
    causes = found.waits.causes["Bake"]
    if rule == FREE:
        assert causes["batching"] == 0 and causes["busy"] > 0
        assert "Batching" not in text
    else:
        assert causes["batching"] > 0.7 * sum(causes.values())
        assert "| Batching |" in text
        assert "Bake" not in found.waits.delays


def test_the_service_of_a_batch_is_fitted_once_for_each_batch(baked):
    log, found, *_ = baked
    groups = group_batches(log, {"Bake"}).members.values()
    times = found.services.times["Bake"]
    assert times.count == len(groups)
    one = [log.activities[group[0]] for group in groups]
    assert times.mean == pytest.approx(
        sum(each.end - each.start for each in one) / len(one)
    )


def test_a_batch_that_waits_until_the_oven_opens():
    """The oven is closed at night, so its capacity decides with the trays in it."""
    path = "Bakery.resources.oven.current_cap"
    steps = [
        {"at": f"{24 * day + hour} hours", "path": path, "value": value}
        for day in range(14)
        for hour, value in ((8, 1), (18, 0))
    ]
    _, log = bakery(
        {"size": 200, "timeout": 0},
        wait=f'users.oven < registry["{path}"]',
        gap=600,
        service=1800,
        days=14,
        extra={"scenario": steps},
    )
    found = discover(log)
    assert found.batches["Bake"].rule == FREE
    condition = found.blueprint["tasks"]["bake"]["wait"]["condition"]
    assert condition == 'users.oven < registry["Discovered.resources.oven.current_cap"]'
    rows = {each.title: each for each in found.comparison.measures}
    assert rows["cycle_time"].distance < 0.35 * mean_cycle(log), found.comparison.text()


def mean_cycle(log):
    """In minutes."""
    times = [
        max(each.end for each in case) - min(each.arrived for each in case)
        for case in log.cases().values()
    ]
    return sum(times) / len(times) / 60


@pytest.mark.parametrize(
    "step, gap",
    [(0.0, 60), (60.0, 60), (60.0, 5), (900.0, 180), (3600.0, 600), (DAY, 3600)],
)
def test_a_log_without_batches_has_none(step, gap):
    """Rounded times make many activities of one worker begin together."""
    rng = random.Random(4)
    at, found = MONDAY, []
    for case in range(3000):
        at += rng.expovariate(1 / gap)
        end = at + rng.expovariate(1 / gap)
        times = [round(each / step) * step if step else each for each in (at, end)]
        who = rng.choice("abc")
        found.append(Activity(str(case), "Work", times[1], times[0], None, who))
    assert not batched_activities(EventLog(tuple(found)))


def test_batches_in_a_log_with_end_times_only():
    _, log = bakery({"size": 5}, service=200)
    ends = log.reduced(starts=False, enabled=False)
    found = discover(ends)
    assert found.batches["Bake"].size == 5
    assert found.services.times["Bake"].mean == pytest.approx(200, rel=0.1)


def test_a_wait_that_no_rule_explains_is_an_approximation():
    """Someone fetches the trays from time to time."""
    rng = random.Random(3)
    found, fetch, waiting = [], MONDAY + 600, []
    at = MONDAY
    for case in range(1500):
        at += rng.expovariate(1 / 60)
        while at > fetch:
            for each, ready in waiting:
                found.append(Activity(each, "Fetch", fetch + 30, fetch, ready, "van"))
            waiting, fetch = [], fetch + rng.uniform(200, 2000)
        found.append(Activity(str(case), "Make", at, at - 10, at - 10, "cook"))
        waiting.append((str(case), at))
    found = discover(EventLog(tuple(found)))
    batch = found.batches["Fetch"]
    assert batch.rule == ABOUT and batch.timeout > 0
    assert "this is an approximation" in report(found)


def test_cases_that_are_saved_up_are_reported():
    """A clerk signs at nine all that came since the day before, one after another."""
    found = []
    for day in range(1, 30):
        start = MONDAY + day * DAY + 9 * 3600
        for number in range(6):
            case, ready = f"{day}-{number}", start - 3600 * (number + 1)
            found.append(Activity(case, "Write", ready, ready - 60, ready - 60, "bo"))
            found.append(Activity(case, "Sign", start + 120, start, ready, "ann"))
            start += 120
    found = discover(EventLog(tuple(found)), run=False)
    assert not found.batches
    (note,) = [each for each in found.notes if "saved up" in each]
    assert note.startswith("174 cases of Sign")


def test_a_log_is_equal_to_itself():
    _, log = bakery({"size": 5, "timeout": 240})
    rows = {each.title: each for each in compare_logs(log, log).measures}
    assert rows["batch_size Bake"].distance == 0
    without = EventLog(tuple(each for each in log.activities if each.name != "Bake"))
    rows = {each.title: each for each in compare_logs(log, without).measures}
    assert rows["batch_size Bake"].distance is None
    assert "does not have this activity" in rows["batch_size Bake"].reason


def test_a_given_blueprint_with_a_batch_keeps_one_oven():
    blueprint, log = bakery({"size": 5, "timeout": 240})
    found = measure(log, blueprint)
    oven = next(each for each in found.changes if each.place == "resources.oven")
    assert oven.after["current_cap"] == 1
    assert found.services["bake"].count == len(group_batches(log, {"Bake"}).members)
    assert "Batching" in measured_report(found)
    assert found.comparison is not None, found.notes
