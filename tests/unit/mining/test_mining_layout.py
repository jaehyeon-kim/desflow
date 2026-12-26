"""`lay_out`: each block of a tree as tasks, and back again through a run."""

import random
from datetime import timezone

import pytest

from desflow.mining import Activity, EventLog
from desflow.mining.blueprint import simulate, to_yaml
from desflow.mining.layout import lay_out, plain_names
from desflow.mining.miner import discover_order
from test_mining_miner import NESTED, SIMPLE, draw, log_of


def tasks_of(traces, **options):
    layout = lay_out(discover_order(log_of(traces)).tree, **options)
    return layout.first, {
        name: {key: value for key, value in task.items() if key != "payload"}
        for name, task in layout.tasks.items()
    }


@pytest.mark.parametrize(
    "traces, first, tasks",
    [
        (["ab"], "a", {"a": {"next": "b"}, "b": {}}),
        # The weights stand on the task before the choice
        (
            ["ab", "ab", "ac"],
            "a",
            {"a": {"next": {"weights": {"b": 2, "c": 1}}}, "b": {}, "c": {}},
        ),
        # A choice at the start has a task of its own
        (
            ["b", "c"],
            "start",
            {"start": {"next": {"weights": {"b": 1, "c": 1}}}, "b": {}, "c": {}},
        ),
        # A step that some cases leave out
        (
            ["abc", "ac", "ac"],
            "a",
            {"a": {"next": {"weights": {"b": 1, "c": 2}}}, "b": {"next": "c"}, "c": {}},
        ),
        # The last step left out: an empty task stands for the end
        (
            ["ab", "a"],
            "a",
            {"a": {"next": {"weights": {"b": 1, "end": 1}}}, "b": {}, "end": {}},
        ),
        # A step repeated by itself
        (
            ["ab", "aab"],
            "a",
            {"a": {"next": {"weights": {"b": 2, "a": 1}}}, "b": {}},
        ),
        # A step between two passes
        (
            ["ab", "axab"],
            "a",
            {
                "a": {"next": {"weights": {"b": 2, "x": 1}}},
                "b": {},
                "x": {"next": "a"},
            },
        ),
        (
            ["abcd", "acbd"],
            "a",
            {
                "a": {"next": "together"},
                "together": {
                    "wait": {"all": {"b": {"task": "b"}, "c": {"task": "c"}}},
                    "next": "d",
                },
                "b": {},
                "c": {},
                "d": {},
            },
        ),
    ],
    ids=[
        "sequence",
        "choice",
        "first",
        "skip",
        "skip last",
        "again",
        "loop",
        "parallel",
    ],
)
def test_the_form_of_each_block(traces, first, tasks):
    assert tasks_of(traces) == (first, tasks)


def test_routing_tasks_publish_nothing():
    layout = lay_out(discover_order(log_of(["b", "c"])).tree)
    assert layout.tasks["start"]["payload"] is None
    assert layout.tasks["b"]["payload"] == {"activity": "b"}


def test_branches_are_listed_by_their_place_in_the_log():
    _, tasks = tasks_of(["abcd", "acbd"], places={"b": 1.6, "c": 1.4})
    assert list(tasks["together"]["wait"]["all"]) == ["c", "b"]


def test_names_of_activities_become_plain_and_stay_apart():
    names = plain_names(["Check stock", "check-stock", "2nd check", "승인", "??"])
    assert list(names.values()) == [
        "check_stock",
        "check_stock_2",
        "_2nd_check",
        "승인",
        "_",
    ]
    # An activity called like a routing task keeps its name
    log = EventLog((Activity("1", "Start", 1.0), Activity("2", "b", 2.0)))
    layout = lay_out(discover_order(log).tree)
    assert layout.names["Start"] == "start" and layout.first == "start_2"


def runnable(traces, cases=400):
    """The tasks of the traces as a blueprint in which every activity takes a minute."""
    layout = lay_out(discover_order(log_of(traces)).tree)
    tasks = {
        name: task if task["payload"] is None else {"service": "minute", **task}
        for name, task in layout.tasks.items()
    }
    return to_yaml(
        {
            "simulation": {"sim_id": "Found", "factor": 0},
            "services": {"minute": {"dist": "exponential", "mean": 60}},
            "arrivals": {
                "cases": {
                    "dist": "constant",
                    "value": 1,
                    "max_events": cases,
                    "spawn": layout.first,
                }
            },
            "tasks": tasks,
            "run": {"until": cases + 1, "drain": True},
        }
    )


@pytest.mark.parametrize("outer, inner, place", NESTED)
def test_nested_blocks_run_and_are_found_again(outer, inner, place):
    parts = ["c", "c"]
    parts[place] = SIMPLE[inner]("a", "b")
    tree = ("seq", "s", SIMPLE[outer](*parts), "e")
    rng = random.Random(3)
    traces = [draw(tree, rng) for _ in range(400)]
    log = simulate(runnable(traces), timezone.utc, seed=5)
    assert len(log.cases()) == 400
    before = discover_order(log_of(traces)).tree
    # Without the overlaps, which a drawn trace does not have either
    after = discover_order(log.reduced(starts=False, enabled=False)).tree
    assert str(after) == str(before)


def test_activities_without_an_order_run():
    rng = random.Random(1)
    traces = [
        "".join(rng.choice("abc") for _ in range(rng.randint(1, 6))) for _ in range(200)
    ]
    layout = lay_out(discover_order(log_of(traces)).tree)
    assert set(layout.names.values()) <= set(layout.tasks)
    log = simulate(runnable(traces, 200), timezone.utc, seed=5)
    assert {each.name for each in log.activities} == set("abc")
