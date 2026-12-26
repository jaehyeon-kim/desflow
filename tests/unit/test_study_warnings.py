"""A study warns of a setting that the model writes again, and warns once."""

import logging

import pytest

from desflow import SimulationContext, replicate
from desflow.analysis import run_experiment

SHOP = """
simulation: {sim_id: Shop, factor: 0, logical_start_time: "2026-03-02 00:00"}
arrivals: {orders: {dist: exponential, mean: 1 min, spawn: pack}}
services: {packing: {dist: exponential, mean: 30 s}}
resources: {packers: {current_cap: 0, max_cap: 3}}
tasks: {pack: {service: packing, resource: packers, payload: {}}}
scenario:
  - {daily: "00:10", path: Shop.resources.packers.current_cap, value: 3}
  - {daily: "00:50", path: Shop.resources.packers.current_cap, value: 0}
run: {until: 2 days}
"""
CAP = "Shop.resources.packers.current_cap"
MOST = "Shop.resources.packers.max_cap"


@pytest.fixture
def shop(tmp_path):
    path = tmp_path / "shop.yaml"
    path.write_text(SHOP, encoding="utf-8")
    return path


def _warnings(caplog, text):
    return [each for each in caplog.messages if text in each]


def _study(shop, tmp_path, **settings):
    return run_experiment(
        {
            "experiment": "hours",
            "model": str(shop),
            "until": "2 days",
            "replications": 2,
            "seed": 1,
            "measures": ["tasks.pack.finished"],
            **settings,
        },
        output=tmp_path / "out",
    )


@pytest.mark.parametrize(
    "settings",
    [{"variants": {"two": {CAP: 2}}}, {"sweep": {CAP: [1, 2]}}],
    ids=["variant", "sweep"],
)
def test_a_setting_that_a_scenario_step_writes_again_is_named(
    shop, tmp_path, caplog, settings
):
    with caplog.at_level(logging.WARNING):
        _study(shop, tmp_path, **settings)
    (text,) = _warnings(caplog, "is also written by a scenario step")
    assert text.startswith(CAP) and "set Shop.resources.packers.max_cap" in text


def test_replicate_names_it_too(shop, caplog):
    with caplog.at_level(logging.WARNING):
        replicate(shop, 2, seed=1, overrides={CAP: 2})
    assert len(_warnings(caplog, "is also written by a scenario step")) == 1


def test_a_setting_that_holds_is_not_named_and_a_clamped_step_warns_once(
    shop, tmp_path, caplog
):
    with caplog.at_level(logging.WARNING):
        found = _study(shop, tmp_path, variants={"three": {}, "two": {MOST: 2}})
    assert not _warnings(caplog, "is also written")
    # Two days in two replications change the capacity four times
    assert len(_warnings(caplog, "is outside [0, max_cap 2]")) == 1
    assert len(found.designs) == 2
    # The next study shows it again
    with caplog.at_level(logging.WARNING):
        replicate(shop, 2, seed=1, overrides={MOST: 2})
    assert len(_warnings(caplog, "is outside [0, max_cap 2]")) == 2


def test_a_task_function_gets_the_context_that_it_names():
    context = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    seen = []

    @context.task()
    def pack(task_id, context):
        seen.append((task_id, context))

    @context.task()
    def ship(task_id, number, context=None):
        seen.append((task_id, number, context))

    context.add_arrival("orders", dist="constant", value=1, max_events=1, spawn="pack")

    def by_hand(context):
        yield from pack("passed", "mine")
        yield from pack("named", context="given")
        yield from ship("last", 7)

    context.add_process(by_hand)
    context.run(until=10)
    assert [each[1:] for each in seen if each[0] in ("passed", "named", "last")] == [
        ("mine",),
        ("given",),
        (7, context),
    ]
    assert (seen[0][1] is context) or any(each[1] is context for each in seen)
