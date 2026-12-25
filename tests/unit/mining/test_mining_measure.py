"""`measure`: the numbers of a given blueprint, taken from a log."""

import math
from copy import deepcopy

import pytest
import yaml

from desflow.mining import Activity, EventLog
from desflow.mining.measure import measure, read_blueprint
from desflow.mining.report import measured_report
from mining_shop import SHOP, shop_log
from test_mining_numbers import MONDAY

# The shop with every number wrong, and a task that the log never shows
WRONG = yaml.safe_load(SHOP)
WRONG["resources"] = {
    "clerks": {"current_cap": 9, "queue": "priority"},
    "packers": {"current_cap": 9},
}
WRONG["services"] = {
    name: {"dist": "constant", "value": 1}
    for name in ("receive", "check", "credit", "pack", "late", "extra")
}
WRONG["arrivals"]["cases"] = {
    "dist": "gamma",
    "shape": 2,
    "scale": 9,
    "spawn": "receive",
    "attributes": WRONG["arrivals"]["cases"]["attributes"],
}
WRONG["tasks"]["pack"]["next"] = {"weights": {"ship": 1, "fix": 1}}
WRONG["tasks"]["ship"]["next"] = {"weights": {"end": 1, "extra": 1}}
WRONG["tasks"]["end"] = {"payload": None}
WRONG["tasks"]["extra"] = {"service": "extra", "payload": {"activity": "Extra"}}


@pytest.fixture(scope="module")
def shop():
    return shop_log()


@pytest.fixture(scope="module")
def measured(shop):
    return measure(shop, WRONG, source="shop.csv")


def test_the_routes_are_kept_and_the_weights_are_measured(measured):
    before, after = WRONG["tasks"], measured.blueprint["tasks"]
    weights = after["pack"]["next"]["weights"]
    count = sum(weights.values())
    assert abs(weights["fix"] / count - 0.1) < 3 * math.sqrt(0.09 / count)
    assert after["ship"]["next"]["weights"] == {"end": measured.cases, "extra": 0}
    assert measured.misfits == 0
    # Nothing but the weights differs
    same = deepcopy(after)
    for name in ("pack", "ship"):
        same[name]["next"] = before[name]["next"]
    assert same == before


def test_the_given_blueprint_is_not_changed(measured):
    assert WRONG["tasks"]["pack"]["next"] == {"weights": {"ship": 1, "fix": 1}}
    assert WRONG["resources"]["packers"] == {"current_cap": 9}


def test_the_services_and_the_capacity_are_measured(measured):
    services = measured.services
    assert services["receive"].mean == pytest.approx(300, rel=0.1)
    # Credit, Call, Fix and Ship share one service, so all their times count
    assert services["credit"].count > 2 * measured.cases
    assert measured.blueprint["resources"]["clerks"]["max_cap"] == 3
    assert measured.blueprint["resources"]["clerks"]["queue"] == "priority"
    arrival = measured.blueprint["arrivals"]["cases"]
    assert arrival["dist"] == "exponential" and "shape" not in arrival
    assert arrival["spawn"] == "receive" and "tier" in arrival["attributes"]


def test_opening_hours_are_steps_only_when_there_is_no_scenario(measured, shop):
    opens = {"daily": "09:00", "days": "mon-fri", "activate": "cases"}
    assert opens in measured.blueprint["scenario"]
    path = "S.resources.packers.current_cap"
    own = {**WRONG, "scenario": [{"at": 5, "path": path, "value": 1}]}
    kept = measure(shop, own, run=False)
    assert kept.blueprint["scenario"] == own["scenario"]
    assert kept.blueprint["resources"]["clerks"]["current_cap"] == 3
    assert "opening hours, which were not written" in " ".join(kept.notes)


def test_the_run_and_the_report(measured):
    names = {each.name for each in measured.comparison.measures}
    assert {"order", "cycle_time", "resource_use"} <= names
    # The payloads name the activities, such as Pack, and the report names the tasks
    assert measured.simulated_waits.causes.keys() == measured.waits.causes.keys()
    text = measured_report(measured)
    assert "| task extra | not in the log |" in text
    assert "| services.receive | dist constant, value 1 | dist exponential" in text
    # Opening hours change more sections than the numbers
    places = {each.place for each in measured.changes}
    assert {"simulation", "scenario", "run"} <= places
    assert "| scenario | not given | " in text and " steps | " in text
    # The delay publishes no event, so the log does not show it
    assert "No time was measured for late" in text


def act(case, name, start, end):
    return Activity(case, name, MONDAY + end, start=MONDAY + start)


SMALL = {
    "simulation": {"sim_id": "S"},
    "services": {"s": {"dist": "constant", "value": 1}},
    "arrivals": {"cases": {"dist": "constant", "value": 1, "spawn": "a"}},
    "tasks": {
        "a": {"service": "s", "payload": {}, "next": {"weights": {"b": 1, "c": 1}}},
        "b": {"service": "s", "payload": {}, "next": "c"},
        "c": {"service": "s", "payload": {}},
    },
    "run": {"until": 100, "drain": True},
}


def test_a_way_that_the_blueprint_does_not_have_is_counted():
    log = EventLog(
        (
            act("1", "a", 0, 5),
            act("1", "c", 5, 9),
            act("2", "a", 10, 15),
            act("2", "b", 15, 20),
            act("2", "c", 20, 29),
            # Nothing leads to b first, or ends after a
            act("3", "b", 30, 35),
            act("3", "a", 35, 39),
        )
    )
    found = measure(log, SMALL)
    assert found.misfits == 1
    assert found.blueprint["tasks"]["a"]["next"]["weights"] == {"b": 1, "c": 1}


def routed(first, tasks, traces):
    """What `measure` finds for cases that take these activities."""
    given = {
        **SMALL,
        "arrivals": {"cases": {"dist": "constant", "value": 1, "spawn": first}},
        "tasks": {
            name: {"payload": None, **task}
            if name in ("both", "pick", "skip", "ok", "inner")
            else {"service": "s", "payload": {}, **task}
            for name, task in tasks.items()
        },
    }
    log = EventLog(
        tuple(
            act(str(case), name, case * 100 + at, case * 100 + at + 1)
            for case, trace in enumerate(traces)
            for at, name in enumerate(trace.split())
        )
    )
    found = measure(log, given, run=False)
    tasks = found.blueprint["tasks"]
    return found.misfits, {
        name: task["next"]["weights"]
        for name, task in tasks.items()
        if "weights" in (task.get("next") or {})
    }


BOTH = {"wait": {"all": {"a": {"task": "a"}, "b": {"task": "b"}}}}


def test_a_loop_around_a_parallel_block_is_counted_once_for_each_pass():
    after = {"next": {"weights": {"ship": 9, "both": 1}}}
    tasks = {"both": {**BOTH, **after}, "a": {}, "b": {}, "ship": {}}
    traces = ["a b ship"] * 5 + ["b a ship"] * 4 + ["a b b a ship"]
    assert routed("both", tasks, traces) == (0, {"both": {"ship": 10, "both": 1}})


def test_a_branch_that_ends_with_no_activity_is_counted():
    wait = {"all": {"a": {"task": "pick"}, "b": {"task": "b"}}}
    tasks = {
        "both": {"wait": wait, "next": "ship"},
        "pick": {"next": {"weights": {"a": 1, "skip": 3}}},
        "skip": {},
        "a": {},
        "b": {},
        "ship": {},
    }
    traces = ["b ship"] * 6 + ["a b ship", "b a ship"]
    assert routed("both", tasks, traces) == (0, {"pick": {"a": 2, "skip": 6}})


def test_a_loop_in_a_branch_is_left_when_the_block_ends():
    tasks = {
        "both": {**BOTH, "next": "ship"},
        "a": {"next": {"weights": {"fix": 1, "ok": 4}}},
        "fix": {"next": "a"},
        "ok": {},
        "b": {},
        "ship": {},
    }
    traces = ["a b ship"] * 4 + ["a fix b a fix a ship"]
    assert routed("both", tasks, traces) == (0, {"a": {"fix": 2, "ok": 5}})


def test_a_block_inside_a_branch():
    tasks = {
        "both": {
            "wait": {"all": {"x": {"task": "inner"}, "b": {"task": "b"}}},
            "next": "ship",
        },
        "inner": {
            "wait": {"all": {"c": {"task": "c"}, "d": {"task": "d"}}},
            "next": {"weights": {"e": 1, "f": 1}},
        },
        **{name: {} for name in "bcdef"},
        "ship": {},
    }
    traces = ["c b d e ship", "d c f b ship", "b c d e ship"]
    assert routed("both", tasks, traces) == (0, {"inner": {"e": 2, "f": 1}})


def test_a_step_that_a_case_leaves_out_does_not_stop_the_count():
    tasks = {
        "a": {"next": "b"},
        "b": {"next": "c"},
        "c": {"next": {"weights": {"d": 1, "e": 1}}},
        "d": {},
        "e": {},
    }
    traces = ["a c d", "a b c e", "a b x c d"]
    assert routed("a", tasks, traces) == (1, {"c": {"d": 2, "e": 1}})


def test_two_tasks_that_publish_one_activity():
    given = deepcopy(SMALL)
    given["tasks"] = {
        "a": {"service": "s", "payload": {"activity": "A"}, "next": "b"},
        "b": {"service": "s", "payload": {"activity": "B"}, "next": "a2"},
        "a2": {"service": "s", "payload": {"activity": "A"}},
    }
    log = EventLog((act("1", "A", 0, 5), act("1", "B", 5, 9), act("1", "A", 9, 12)))
    found = measure(log, given, run=False)
    assert found.misfits == 0 and found.not_seen == ()
    assert "The tasks a and a2 publish the same activity" in " ".join(found.notes)


def test_a_task_with_the_name_of_a_service_of_another_task():
    given = deepcopy(SMALL)
    given["services"] = {"b": {"dist": "constant", "value": 1}}
    given["tasks"] = {
        "a": {"service": "b", "payload": {}, "next": "b"},
        "b": {"service_time": 30, "payload": {}},
    }
    pairs = [(act(str(n), "a", 0, 5), act(str(n), "b", 5, 95)) for n in range(30)]
    found = measure(EventLog(tuple(sum(pairs, ()))), given, run=False)
    # The 90 seconds of the task b are not times of the service b
    assert found.services["b"].mean == 5 and found.services["b"].count == 30


def test_a_run_ends_when_the_blueprint_does_not_say_when():
    given = {name: section for name, section in SMALL.items() if name != "run"}
    log = EventLog(tuple(act(str(n), "a", n * 10, n * 10 + 5) for n in range(20)))
    found = measure(log, given)
    assert found.comparison is not None and "run" not in found.blueprint


def test_a_run_in_segments_does_not_stay_with_opening_hours(shop):
    given = deepcopy(WRONG)
    given["run"] = {"until": "1 day", "segments": [{"until": "1 h"}]}
    given.pop("scenario", None)
    found = measure(shop, given)
    assert found.blueprint["run"].keys() == {"until", "drain"}
    assert found.comparison is not None
    assert "run.segments was left out" in " ".join(found.notes)


def test_parts_that_are_not_measured_are_named():
    given = deepcopy(SMALL)
    given["resources"] = {"p": {"current_cap": 1}, "q": {"current_cap": 1}}
    given["tasks"]["a"]["resource"] = ["p", "q"]
    del given["tasks"]["b"]["service"]
    given["tasks"]["b"]["service_time"] = 30
    log = EventLog((act("1", "a", 0, 5), act("1", "b", 5, 9), act("1", "c", 9, 12)))
    notes = " ".join(measure(log, given, run=False).notes)
    assert "The service_time of b was kept" in notes
    assert "The resources of a were kept" in notes


def test_a_file_with_an_on_list_is_written_so_that_it_loads(tmp_path):
    path = tmp_path / "model.yaml"
    path.write_text(ON)
    log = EventLog(tuple(act(str(n), "a", n * 10, n * 10 + 5) for n in range(20)))
    found = measure(log, read_blueprint(path))
    assert found.comparison is not None
    signal = found.blueprint["signals"]["go"]
    assert signal["on"] == [{"path": "S.variables.n", "value": 1}]
    # The value of the environment is read when the file runs
    assert found.blueprint["resources"]["p"]["current_cap"] == "${CAP:-3}"


def test_a_blueprint_that_fails_in_its_run_is_still_measured(tmp_path):
    path = tmp_path / "model.yaml"
    path.write_text(ON.replace("once: false", "once: true"))
    log = EventLog(tuple(act(str(n), "a", n * 10, n * 10 + 5) for n in range(20)))
    found = measure(log, read_blueprint(path))
    assert found.comparison is None and found.services["s"].mean == 5
    assert "was not run: signal 'go' is one-shot" in " ".join(found.notes)


ON = """
simulation: {sim_id: S}
variables: {n: 0}
resources:
  p:
    current_cap: ${CAP:-3}
services: {s: {dist: constant, value: 1}}
arrivals: {cases: {dist: constant, value: 1, spawn: a}}
signals: {go: {once: false, on: [{path: S.variables.n, value: 1}]}}
tasks: {a: {service: s, payload: {}, signal: go}}
run: {until: 100, drain: true}
"""


def test_names_are_matched_by_a_given_table():
    log = EventLog((act("1", "A", 0, 5), act("1", "Finish", 5, 9), act("1", "x", 9, 9)))
    found = measure(log, SMALL, {"Finish": "c"})
    assert found.activities == {"A": "a", "Finish": "c"}
    assert found.no_task == {"x": 1} and found.not_seen == ("b",)
    with pytest.raises(ValueError, match="no task 'z'"):
        measure(log, SMALL, {"Finish": "z"})
    with pytest.raises(ValueError, match="no activity 'Start'"):
        measure(log, SMALL, {"Start": "a"})


def test_a_log_of_another_process_is_refused():
    with pytest.raises(ValueError, match="no activity of the log is a task"):
        measure(EventLog((act("1", "z", 0, 5),)), SMALL)


@pytest.mark.parametrize(
    "text, message",
    [
        ("tasks: {a: !include a.yaml}", "cannot be written again"),
        ("a: [", "not a YAML file"),
        ("resources: {}", "has no tasks"),
    ],
    ids=["tag", "not yaml", "no tasks"],
)
def test_a_file_that_cannot_be_measured_is_refused(tmp_path, text, message):
    path = tmp_path / "model.yaml"
    path.write_text(text)
    with pytest.raises(ValueError, match=message):
        read_blueprint(path)
