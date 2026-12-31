"""`explain` gives a value only where a run agrees, and leaves out what its formulas do not cover.

Each model of the capture (the cases of `test_second_run.py`) that `analyze`
gives a compared value is verified with 5 replications and must show no "differs". The
same model with an arrival `group` of 3, every arrival off (`active: false`), a spawn
`count` of 3, an `on:` entry that sets another resource's capacity, an arrival or a
service, or a resource family must have no compared value for each resource it
touches. The statistics `pairs` names are among those a run publishes, also for a
resource family.
"""

import importlib.util
import textwrap
from pathlib import Path
from typing import Any, Dict, List, Optional

# The capture restores `sys.modules` after each model, so a library that a model
# imports would be loaded again for each, and its old copies stay in memory
import faker  # noqa: F401
import pyarrow.parquet  # noqa: F401
import pyiceberg.catalog.rest  # noqa: F401
import pyiceberg.table  # noqa: F401
import pytest
import scipy.optimize  # noqa: F401
import scipy.stats  # noqa: F401

from desflow import SimulationContext
from desflow.analysis.models import run_once
from desflow.blueprint import BlueprintError
from desflow.builder.arrivals import ArrivalPlan
from desflow.builder.context import parts_of
from desflow.explain import analyze, build_graph, verify
from desflow.explain.features import CHANGED_DEMAND, model_features
from desflow.explain.pairs import pairs
from desflow.explain.support import static_marks

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "connector_cases", ROOT / "tests" / "unit" / "test_connector_second_run.py"
)
assert _spec is not None and _spec.loader is not None
cases = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cases)
MODELS = cases.second_run.CASES
IDS = [case[0] for case in MODELS]


def _analysis(context: Any):
    return analyze(build_graph(context))


def _compared(explanation: Any) -> Dict[str, Optional[float]]:
    return {r.name: r.utilization for r in explanation.resources}


# Files of the capture that hold no model, or one that does not build here
_CI = "a file for a CI service, not a model"
NOT_BUILT: Dict[str, str] = {
    "file:docs/snippets/ci/.pre-commit-config.yaml": _CI,
    "file:docs/snippets/ci/model-tests.yml": _CI,
    "file:docs/snippets/ci/pipeline.yml": _CI,
    "file:docs/snippets/full/blueprints/blueprint_error.yaml": "wrong on purpose",
    "file:docs/snippets/yaml/python_error.yaml": "wrong on purpose",
    "file:docs/snippets/yaml_build/secret_password.yaml": "needs SHOP_PASSWORD",
    "file:tests/known_cases/dx_23/model.yaml": "needs KAFKA_CA_FILE",
    "file:tests/known_cases/st_rt5/model.yaml": "ends at 0, which is refused",
}


def _built(name: str, make: Any) -> Any:
    """The model's context. One of `NOT_BUILT` is skipped, and must still fail."""
    if name in NOT_BUILT:
        with pytest.raises(BlueprintError):
            make()
        pytest.skip(NOT_BUILT[name])
    return make()


def _models(name: str, make: Any):
    """The resources' compared values, or None when no resource is compared."""
    context = _built(name, make)
    found = _compared(_analysis(context))
    if not any(value is not None for value in found.values()):
        return None
    return found


# Models that are not verified, each with its reason
NOT_VERIFIED: Dict[str, str] = {
    "blueprint:resource_priority.yaml": (
        "its arrivals have constant gaps of 100 and 101 seconds, so a run of 5000 "
        "seconds holds 49 arrivals where the rate gives 49.5, and the measure is "
        "1.7 percent below the formula in every replication"
    ),
}


# Models at a utilization of 0.9, whose queue and wait vary so much between seeds that
# five replications of 5000 seconds differ from the formula for some seeds (3 of 6 seeds
# checked); ten times as long agrees for 5 of the 6
LONGER_RUN = {
    "file:examples/gallery/urgent_tickets_are_served_first.yaml": 50000.0,
    # An order every 6 minutes, so 5000 seconds hold about 14
    "file:docs/snippets/yaml/fit_a_distribution.yaml": 576000.0,
}


@pytest.mark.every_model
@pytest.mark.parametrize("name,make,until,run", MODELS, ids=IDS)
def test_a_compared_value_agrees_with_five_replications(name, make, until, run):
    if name in NOT_VERIFIED:
        pytest.skip(NOT_VERIFIED[name])
    with cases._capture_environment():
        if _models(name, make) is None:
            pytest.skip("no resource has a compared value")
        explanation = _analysis(_built(name, make))
        # Long enough that the entities cut off at the end are a small part of a run
        end = max(
            LONGER_RUN.get(name, 5000.0),
            until if isinstance(until, (int, float)) else 0.0,
        )
        checked = verify(make, explanation, until=end, seed=3, replications=5)
    assert checked.verification is not None
    differ = [
        f"{c.node} {c.measure}: {c.analytical} against {c.measured}"
        for c in checked.verification.comparisons
        if c.differs
    ]
    assert not differ, f"{name}: {differ}"


@pytest.mark.every_model
def test_enough_models_are_compared():
    """A change that leaves the models without a compared value would turn the test
    above into skips. 84 of the 774 had one on 28 Dec 2026."""
    compared = 0
    for name, make, _, _ in MODELS:
        if name not in NOT_BUILT:
            with cases._capture_environment():
                compared += _models(name, make) is not None
    assert compared >= 80


def _mutated(name: str, make: Any, kind: str):
    """The model's context changed as `kind` says, with the resources it touches, or
    None when the model has nothing to change."""
    context = _built(name, make)
    parts = parts_of(context)
    before = _compared(_analysis(context))
    compared = {n for n, v in before.items() if v}
    if not compared:
        return None
    if kind in ("group", "active"):
        for arrival in [*parts.arrivals.configs, *parts.arrivals.replays]:
            plan = parts.arrivals.plans.setdefault(arrival, ArrivalPlan())
            if kind == "group":
                plan.group = 3
            else:
                plan.active = False
    elif kind == "spawn":
        specs = [s for s in parts.tasks.specs.values() if s.spawn is not None]
        if not specs:
            return None
        for spec in specs:
            spec.spawn = {**(spec.spawn or {}), "count": 3}
    elif kind == "on":
        if len(parts.holders.resources_config) < 2 or not parts.tasks.specs:
            return None
        first = next(iter(parts.tasks.specs.values()))
        touched = sorted(compared)[0]
        first.on.append(
            {"path": f"{context.sim_id}.resources.{touched}.current_cap", "value": 1}
        )
        return context, {touched}
    elif kind == "family":
        touched = sorted(compared)[0]
        parts.families.declare("resource", touched, True, 2, {})
        return context, {touched}
    return context, compared


@pytest.mark.every_model
@pytest.mark.parametrize("kind", ["group", "active", "spawn", "on", "family"])
@pytest.mark.parametrize("name,make,until,run", MODELS, ids=IDS)
def test_a_part_the_formulas_leave_out_leaves_its_resources_uncompared(
    name, make, until, run, kind
):
    with cases._capture_environment():
        found = _mutated(name, make, kind)
        if found is None:
            pytest.skip("nothing to change in this model")
        context, touched = found
        after = _compared(_analysis(context))
    left = {n: after[n] for n in touched if after.get(n) is not None}
    assert not left, f"{name}: with {kind}, still compared: {left}"


SHOP = """\
simulation: {{sim_id: S, factor: 0, random_seed: 1}}
resources: {{desk: {{{desk}}}}}
services: {{work: {{dist: exponential, rate: 1.0}}}}
arrivals: {{orders: {{dist: exponential, rate: {rate}, spawn: serve, {arrival}}}}}
tasks: {{serve: {{service: work, resource: {resource}, payload: {{}}}}}}
run: {{until: 2000}}
"""


def _context(tmp_path: Path, **fields: str) -> SimulationContext:
    values = {
        "desk": "current_cap: 1",
        "rate": "0.3",
        "arrival": "initial: 0",
        "resource": "desk",
        **fields,
    }
    path = tmp_path / "m.yaml"
    path.write_text(textwrap.dedent(SHOP.format(**values)))
    return SimulationContext.from_yaml(path)


@pytest.mark.parametrize(
    "fields",
    [
        {"arrival": "group: 3"},
        {"arrival": "active: false"},
    ],
    ids=["group", "active"],
)
def test_an_arrival_the_formulas_leave_out_gives_no_compared_value(tmp_path, fields):
    explanation = _analysis(_context(tmp_path, **fields))
    assert [r.utilization for r in explanation.resources] == [None]
    assert explanation.arrivals[0].rate is None


def test_a_family_is_a_feature_and_pairs_name_a_published_statistic(tmp_path):
    context = _context(
        tmp_path,
        desk="family: true, current_cap: 1",
        resource="{of: desk, key: attr.i}",
        rate="1.8",
        arrival="attributes: {i: {gen: one_of, choices: [0, 1, 2]}}",
    )
    explanation = _analysis(context)
    assert [r.utilization for r in explanation.resources] == [None]
    published = run_once(
        lambda: _context(
            tmp_path,
            desk="family: true, current_cap: 1",
            resource="{of: desk, key: attr.i}",
            rate="1.8",
            arrival="attributes: {i: {gen: one_of, choices: [0, 1, 2]}}",
        ),
        seed=1,
        until=200,
        stats="typical",
    )
    names = {n.removeprefix(f"{published.sim_id}.stats.") for n in published.readings}
    missing: List[str] = [
        p.statistic for p in pairs(explanation, 200) if p.statistic not in names
    ]
    assert not missing, missing


def test_a_spawn_count_other_than_one_is_a_feature(tmp_path):
    path = tmp_path / "m.yaml"
    path.write_text(
        textwrap.dedent(
            """\
            simulation: {sim_id: C, factor: 0, random_seed: 1}
            resources: {desk: {current_cap: 1}}
            services: {work: {dist: exponential, rate: 1.0}}
            arrivals: {orders: {dist: exponential, rate: 0.25, spawn: intake}}
            tasks:
              intake: {payload: {}, spawn: {task: serve, count: 3}}
              serve: {service: work, resource: desk, payload: {}}
            run: {until: 2000}
            """
        )
    )
    explanation = _analysis(SimulationContext.from_yaml(path))
    assert [r.utilization for r in explanation.resources] == [None]


def test_an_on_entry_that_sets_another_resources_capacity_is_a_feature(tmp_path):
    path = tmp_path / "m.yaml"
    path.write_text(
        textwrap.dedent(
            """\
            simulation: {sim_id: S, factor: 0, random_seed: 1}
            resources: {front: {current_cap: 1}, back: {current_cap: 4, max_cap: 4}}
            services: {quick: {dist: exponential, rate: 10.0}, slow: {dist: exponential, rate: 1.0}}
            arrivals: {a: {dist: exponential, rate: 0.2, spawn: one}, b: {dist: exponential, rate: 0.8, spawn: two}}
            tasks:
              one: {service: quick, resource: front, payload: {}, on: [{path: S.resources.back.current_cap, value: 1}]}
              two: {service: slow, resource: back, payload: {}}
            run: {until: 2000}
            """
        )
    )
    explanation = _analysis(SimulationContext.from_yaml(path))
    assert {r.name: r.utilization for r in explanation.resources}["back"] is None


@pytest.mark.parametrize(
    "task",
    [
        "on: [{deactivate: orders}]",
        "on: [{activate: orders}]",
        "deactivate: orders",
        "activate: orders",
    ],
)
def test_a_task_that_turns_an_arrival_on_or_off_gives_no_compared_value(tmp_path, task):
    file = tmp_path / "m.yaml"
    file.write_text(
        textwrap.dedent(
            f"""\
            simulation: {{sim_id: S, factor: 0, random_seed: 1}}
            resources: {{packers: {{current_cap: 1, max_cap: 1}}}}
            services: {{packing: {{dist: exponential, rate: 1.0}}}}
            arrivals:
              bell: {{dist: constant, value: 100, max_events: 1, spawn: ring}}
              orders: {{dist: exponential, rate: 0.5, spawn: pack}}
            tasks:
              ring: {{{task}, payload: {{}}}}
              pack: {{service: packing, resource: packers, payload: {{}}}}
            run: {{until: 2000}}
            """
        )
    )
    explanation = _analysis(SimulationContext.from_yaml(file))
    assert {r.name: r.utilization for r in explanation.resources}["packers"] is None


@pytest.mark.parametrize(
    "path, value",
    [("S.arrival.orders.rate", 0.9), ("S.service.packing.rate", 0.2)],
)
def test_an_on_entry_that_sets_an_arrival_or_a_service_gives_no_compared_value(
    tmp_path, path, value
):
    file = tmp_path / "m.yaml"
    file.write_text(
        textwrap.dedent(
            f"""\
            simulation: {{sim_id: S, factor: 0, random_seed: 1}}
            resources: {{packers: {{current_cap: 1, max_cap: 1}}}}
            services: {{packing: {{dist: exponential, rate: 1.0}}}}
            arrivals:
              kick: {{dist: constant, value: 1, max_events: 1, spawn: kick}}
              orders: {{dist: exponential, rate: 0.1, spawn: pack}}
            tasks:
              kick: {{on: [{{path: {path}, value: {value}}}], payload: {{}}}}
              pack: {{service: packing, resource: packers, payload: {{}}}}
            run: {{until: 2000}}
            """
        )
    )
    context = SimulationContext.from_yaml(file)
    explanation = _analysis(context)
    assert {r.name: r.utilization for r in explanation.resources}["packers"] is None
    reasons = static_marks(build_graph(context)).values()
    assert all(CHANGED_DEMAND in r for r in reasons)


def test_a_scenario_step_that_switches_an_arrival_changes_demand(tmp_path):
    file = tmp_path / "m.yaml"
    file.write_text(
        textwrap.dedent(
            """\
            simulation: {sim_id: S, factor: 0, random_seed: 1}
            resources: {packers: {current_cap: 1, max_cap: 1}}
            services: {packing: {dist: exponential, rate: 1.0}}
            arrivals:
              orders: {dist: exponential, rate: 0.1, spawn: pack}
            tasks:
              pack: {service: packing, resource: packers, payload: {}}
            scenario: [{at: 1000, deactivate: orders}]
            run: {until: 2000}
            """
        )
    )
    context = SimulationContext.from_yaml(file)
    assert CHANGED_DEMAND in model_features(context)
