"""The fault an evaluation plants and the score of an answer."""

import pytest

pytest.importorskip("nicegui")

from desflow.server.scoring import Planted, needs_goal, planted, score, steps_of  # noqa: E402

BLOCK = {
    "no_fault": 0.2,
    "faults": {
        "slow": {"at": {"low": 100.0, "high": 200.0}, "steps": [{"set": {"a": 1}}]},
        "few": {"at": 50.0, "steps": [{"set": {"b": 1}, "key": None}]},
    },
    "goal": {"measure": "tasks.pack.wait_mean", "min": None, "max": 60.0},
}
CLOCK = (0.0, 1000.0)
SLOW = Planted("slow", 150.0)


def test_a_seed_always_plants_the_same_fault():
    drawn = [planted(BLOCK, seed) for seed in range(2000)]
    assert drawn == [planted(BLOCK, seed) for seed in range(2000)]
    share = {
        name: sum(one.fault == name for one in drawn) / 2000
        for name in ("none", "slow", "few")
    }
    assert share == pytest.approx({"none": 0.2, "slow": 0.4, "few": 0.4}, abs=0.04)
    slow = [one.at for one in drawn if one.fault == "slow"]
    assert 100 <= min(slow) < 105 and 195 < max(slow) <= 200
    assert {one.at for one in drawn if one.fault == "few"} == {50.0}
    assert {one.at for one in drawn if one.fault == "none"} == {None}


def test_the_steps_of_a_fault_begin_at_its_time():
    assert steps_of(BLOCK, SLOW) == [{"at": 150.0, "set": {"a": 1}}]
    assert steps_of(BLOCK, Planted("few", 50.0)) == [{"at": 50.0, "set": {"b": 1}}]
    assert steps_of(BLOCK, Planted("none", None)) == []


@pytest.mark.parametrize(
    ("fault", "began_at", "measured", "expected"),
    [
        ("few", 150, 10, 0),
        ("none", None, 10, 0),
        ("slow", 150, 10, 1),
        ("slow", 250, 60, 1),
        ("slow", 251, 60, 2 / 3),
        ("slow", None, 60, 2 / 3),
        ("slow", 150, 61, 2 / 3),
        ("slow", 150, None, 2 / 3),
        ("slow", 900, 61, 1 / 3),
    ],
)
def test_the_score_is_the_mean_of_its_parts(fault, began_at, measured, expected):
    answer = {"fault": fault, "began_at": began_at}
    points, parts = score(BLOCK, SLOW, answer, CLOCK, measured)
    assert points == pytest.approx(expected)
    assert points == pytest.approx(sum(parts.values()) / len(parts))


def test_no_fault_is_right_or_wrong_without_other_parts():
    none = Planted("none", None)
    right = {"fault": "none", "began_at": None}
    assert score(BLOCK, none, right, CLOCK, None) == (1.0, {"fault": 1.0})
    assert score(BLOCK, none, {"fault": "slow", "began_at": 1}, CLOCK, None)[0] == 0
    assert not needs_goal(BLOCK, "none", right)


def test_the_start_of_the_clock_counts_and_a_goal_is_optional():
    block = {**BLOCK, "goal": None}
    answer = {"fault": "slow", "began_at": 5150}
    assert score(block, SLOW, answer, (5000.0, 6000.0), None)[0] == 1
    assert not needs_goal(block, "slow", answer)
    assert needs_goal(BLOCK, "slow", answer)


def test_the_order_of_the_faults_does_not_count():
    """PostgreSQL gives the keys of a block in an order of its own."""
    turned = {**BLOCK, "faults": dict(reversed(BLOCK["faults"].items()))}
    assert list(turned["faults"]) != list(BLOCK["faults"])
    drawn = [planted(BLOCK, seed) for seed in range(50)]
    assert drawn == [planted(turned, seed) for seed in range(50)]
