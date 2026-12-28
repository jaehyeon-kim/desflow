"""Faults of design that a small test model does not show: work that grows faster than the
model or the run, objects that stay after their use, and files at the edge of what a
person writes."""

import importlib
import json
import sys
import time

import numpy as np
import pytest
import simpy

from desflow import SimulationContext
from desflow.analysis.intervals import t_quantile
from desflow.analysis.runner import run_experiment
from desflow.blueprint import model_check
from desflow.blueprint.loader import BlueprintError
from desflow.builder import arrivals
from desflow.builder import task as task_module
from desflow.builder.runs import RunState
from desflow.cli import _client
from desflow.core import replay
from desflow.core.expressions import Expression, Scope
from desflow.mining import generators, links, schemas
from desflow.models.distributions import get_distribution
from desflow.models.params import DistributionConfig
from desflow.values.models import Sample
from tests.conformance.harness import run_builder

SHOP = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1%s}
resources: {packer: {current_cap: 1, max_cap: 9}}
services: {packing: {dist: exponential, rate: 1}}
arrivals: {orders: {dist: exponential, rate: 1, spawn: pack}}
tasks: {pack: {service: packing, resource: packer, payload: {e: packed}}}
stats: basic
"""


def load(folder, text):
    (folder / "model.yaml").write_text(text, encoding="utf-8")
    return SimulationContext.from_yaml(folder / "model.yaml")


def events_of(app, until):
    return [
        (one["sim_ts"], one["key"], one["task"], one["value"])
        for one in run_builder(app, until)
        if one["stream_type"] == "event"
    ]


# The engine


def test_a_wait_that_cannot_be_built_leaves_no_condition(tmp_path):
    """Every tenth entity has no limit, so its wait fails after its first branch, a
    condition, was made. The conditions of those entities are not evaluated for ever."""
    app = load(
        tmp_path,
        """
simulation: {sim_id: S, factor: 0, random_seed: 1}
variables: {open: 0}
arrivals:
  jobs:
    dist: constant
    value: 1
    max_events: 40
    attributes: {n: {gen: sequence}}
    spawn: hold
tasks:
  hold:
    wait:
      any:
        ready: {condition: "registry['S.variables.open'] == 1"}
        late: {timeout: "1 / (attr.n % 10)"}
    payload: {e: went}
""",
    )
    app.on_unhandled_failure = "continue"
    seen = {}

    @app.add_process
    def look(context):
        yield context.env.timeout(100)
        seen["left"] = len(context.env.change_watchers)

    app.run(until=101, on_unhandled_failure="continue")
    assert seen["left"] == 0


def test_a_subscription_ends_with_its_subscriber():
    app = SimulationContext(sim_id="S", factor=0, random_seed=1)
    seen = {}

    @app.add_process
    def watch(context):
        never = context.env.event()
        soon = context.env.timeout(5, value="open")
        told = []

        def short():
            context.subscribe(never)
            yield context.env.timeout(1)

        def long():
            context.subscribe(soon)
            try:
                yield context.env.timeout(50)
            except simpy.Interrupt as interrupt:
                told.append((context.env.now, interrupt.cause["value"]))

        for _ in range(20):
            context.env.process(short())
        context.env.process(long())
        yield context.env.timeout(10)
        seen["left"], seen["told"] = len(never.callbacks), told

    app.run(until=11)
    assert seen == {"left": 0, "told": [(5, "open")]}


RESTART = """
simulation: {sim_id: S, factor: 0, random_seed: 4}
arrivals:
  jobs:
    dist: exponential
    mean: 3
    %s
    off_mode: restart
    spawn: work
tasks:
  work: {payload: {e: work}}
  switch: {payload: {e: switch}}
scenario:
  - {at: 20, deactivate: [jobs]}
  - {at: 35, activate: [jobs]}
  - {at: 41, deactivate: [jobs]}
  - {at: 47, activate: [jobs]}
"""


@pytest.mark.parametrize("loops", ["count: 25", "group: 2"])
def test_a_source_that_restarts_gives_the_records_of_simpy(
    loops, tmp_path, monkeypatch
):
    found = events_of(load(tmp_path, RESTART % loops), 80)
    monkeypatch.setattr(
        arrivals.ArrivalRun,
        "_due_or_change",
        lambda self, arrival, due: due | self._change(arrival),
    )
    assert found == events_of(load(tmp_path, RESTART % loops), 80)
    times = [at for at, *_ in found]
    assert times and not [at for at in times if 20 < at <= 35 or 41 < at <= 47]


def test_the_number_of_running_instances_makes_no_scope(monkeypatch):
    made = []

    class Run:
        def scope(self):
            made.append(1)
            return Scope(names={"n": len(made)})

    state = RunState()
    state.running["work"] = [Run() for _ in range(50)]
    scope = Scope(instances=state.instance_scopes)
    assert Expression("running(work)").evaluate(scope) == 50
    assert made == []


def test_a_scope_with_other_fields_leaves_the_first_as_it_was():
    scope = Scope(names={"a": 1})
    inner = scope._with(item=3, has_item=True)
    assert (inner.item, inner.has_item, inner.names) == (3, True, {"a": 1})
    assert not scope.has_item and type(inner) is Scope


def test_a_name_is_taken_apart_once_and_reads_each_scope():
    read = Expression("attr.size + attr.size")
    assert [read.evaluate(Scope(attributes={"size": n})) for n in (1, 5)] == [2, 10]


@pytest.mark.parametrize("name", ["weights", "counts"])
def test_a_weighted_draw_is_the_one_that_numpy_chooses(name):
    numbers = [3, 0, 1.5, 7, 0.5]
    given = {"values": [1, 2, 3, 4, 5], "weights": numbers}
    if name == "counts":
        given = {"edges": [0, 1, 2, 3, 4, 5], "counts": numbers}
    config = DistributionConfig(dist="empirical", **given)
    draw = get_distribution("empirical").draw
    ours, theirs = np.random.default_rng(8), np.random.default_rng(8)
    share = np.asarray(numbers) / sum(numbers)
    for _ in range(300):
        place = theirs.choice(5, p=share)
        expected = (
            config.values[place]
            if name == "weights"
            else theirs.uniform(place, place + 1)
        )
        assert draw(config, ours) == expected
    # Another list of weights is not taken for the first
    config = DistributionConfig(dist="empirical", values=[1, 2], weights=[0, 1])
    assert {draw(config, ours) for _ in range(20)} == {2}


def test_a_sample_of_constants_makes_its_distribution_once(tmp_path, monkeypatch):
    made = []
    real = Sample.config
    monkeypatch.setattr(
        Sample, "config", lambda self, given: made.append(1) or real(self, given)
    )
    text = SHOP % ""
    text = text.replace(
        "{e: packed}", "{size: {gen: sample, dist: lognormal, mean: 3, std: 1}}"
    )
    app = load(tmp_path, text)
    loaded = len(made)
    found = events_of(app, 200)
    sizes = {value["size"] for *_, value in found if value and "size" in value}
    assert len(sizes) > 50 and len(made) - loaded <= 1


@pytest.mark.parametrize(
    "cases, on, expected",
    [
        ({"a": 1, "b": 2}, "b", 2),
        ({"a": 1}, "c", "none"),
        ({1: "one", 2: "two"}, 2, "two"),
        ({1: "one", 2: "two"}, "2", "two"),
        ({"2": "text", 2: "number"}, 2, "text"),
        ({1: "one"}, 1.0, "one"),
        ({1: "one"}, True, "one"),
        ({"yes": "y"}, True, "y"),
        ({1.0: "one"}, 1, "one"),
    ],
)
def test_a_switch_finds_the_case_it_found_before(cases, on, expected):
    from desflow.values import generator
    from desflow.values.runtime import ValueRuntime

    node = generator({"gen": "switch", "on": on, "cases": cases, "default": "none"})
    run = ValueRuntime.__new__(ValueRuntime)
    run.evaluate = lambda value, scope: value
    assert node.evaluate(run, Scope()) == expected


def test_the_timer_of_a_full_batch_lets_its_members_go(tmp_path):
    app = load(
        tmp_path,
        """
simulation: {sim_id: S, factor: 0, random_seed: 1}
resources: {oven: {current_cap: 1}}
services: {bake: {dist: constant, value: 1}}
arrivals: {loaves: {dist: constant, value: 1, max_events: 40, spawn: baking}}
tasks:
  baking:
    resource: oven
    service: bake
    batch: {size: 4, timeout: 1000 h}
    payload: {e: baked}
""",
    )
    seen = {}

    @app.add_process
    def look(context):
        yield context.env.timeout(100)
        seen["held"] = [
            event
            for at, *_, event in context.env._queue
            if at > 1e6 and event.callbacks
        ]

    app.run(until=101)
    assert seen["held"] == []


def test_the_registry_is_put_back_when_the_teardown_is_stopped(monkeypatch):
    app = SimulationContext(sim_id="S", factor=0, random_seed=1)
    app.start(until=5)
    done = []
    monkeypatch.setattr(app, "_restore", lambda: done.append(1))
    real = app.env.teardown

    def stopped():
        real()
        raise KeyboardInterrupt

    monkeypatch.setattr(app.env, "teardown", stopped)
    with pytest.raises(KeyboardInterrupt):
        app.close()
    assert done == [1]


OVERLAPS = """
simulation: {sim_id: S, factor: 0, random_seed: 2}
arrivals:
  jobs: {dist: constant, value: 1, attributes: {n: {gen: sequence}}, spawn: work}
  looks: {dist: constant, value: 3, spawn: look}
tasks:
  work: {service_time: 0.5, payload: {n: {gen: attr, name: n}}}
  look:
    service_time: 5
    wait: {running: {task: work, whole_flow: true}}
    payload: {e: looked}
"""


def test_ended_flows_go_while_there_is_always_one_that_waits(tmp_path):
    app = load(tmp_path, OVERLAPS)
    seen = {}

    @app.add_process
    def look(context):
        yield context.env.timeout(3000)
        seen["listed"] = len(context._run.flow_runs["work"])

    app.run(until=3001)
    assert seen["listed"] < 200


# Analysis


def experiment(folder, text, **more):
    (folder / "shop.yaml").write_text(text, encoding="utf-8")
    (folder / "observed.csv").write_text(
        "statistic,value\ntasks.pack.count,540\n", encoding="utf-8"
    )
    lines = {
        "experiment": "e",
        "model": "shop.yaml",
        "replications": 2,
        "seed": 1,
        "measures": ["tasks.pack.wait_mean"],
        "output": "out",
        **more,
    }
    (folder / "e.yaml").write_text(json.dumps(lines), encoding="utf-8")
    return run_experiment(folder / "e.yaml")


def test_an_experiment_measures_from_the_start_of_the_clock(tmp_path):
    text = SHOP % ", initial_time: 8 h"
    experiment(tmp_path, text, until="9 h", warmup="10 min")
    kept = json.loads((tmp_path / "out/experiment.json").read_text(encoding="utf-8"))
    assert kept["settings"]["initial_time"] == 28800
    report = (tmp_path / "out/report.md").read_text(encoding="utf-8")
    assert "Start of the clock" in report
    with pytest.raises(ValueError, match="warm"):
        experiment(tmp_path, text, until="9 h", warmup="1 h")


def test_a_quantile_is_worked_out_once():
    t_quantile.cache_clear()
    assert len({t_quantile(0.975, 9) for _ in range(5)}) == 1
    assert t_quantile.cache_info().misses == 1


# Mining


def test_numbers_that_are_nearly_equal_give_one_value():
    numbers = [0.1, 0.10000000000000002, 0.09999999999999999] * 10
    low, high = generators._around(min(numbers), max(numbers), False)
    assert low <= high


def test_definitions_that_name_each_other_end():
    names = [f"D{n}" for n in range(15)]
    definitions = {
        name: {
            "type": "object",
            "properties": {
                f"f{k}": {"$ref": f"#/$defs/{names[(n + k) % 15]}"} for k in range(1, 7)
            }
            | {"id": {"type": "string"}},
        }
        for n, name in enumerate(names)
    }
    schema = {"$ref": "#/$defs/D0", "$defs": definitions}
    begun = time.monotonic()
    found = schemas.read_json_schema(schema, "order")
    assert found is not None and time.monotonic() - begun < 20


def test_the_table_of_two_columns_is_the_one_that_unique_gives():
    rng = np.random.default_rng(3)
    parent, child = rng.integers(0, 4, 5000), rng.integers(0, 6, 5000) * 2
    _, rows = np.unique(parent, return_inverse=True)
    _, columns = np.unique(child, return_inverse=True)
    plain = np.zeros((rows.max() + 1, columns.max() + 1))
    np.add.at(plain, (rows, columns), 1)
    assert np.array_equal(links._table(parent, child), plain)


# Blueprints


def test_generators_of_one_file_share_its_rows(tmp_path, monkeypatch):
    reads = []
    real = replay.read_records
    monkeypatch.setattr(
        replay, "read_records", lambda path: reads.append(path) or real(path)
    )
    rows = tmp_path / "rows.csv"
    rows.write_text("name,size\na,1\nb,2\n", encoding="utf-8")
    text = (SHOP % "").replace(
        "{e: packed}",
        "{one: {gen: row, file: rows.csv}, two: {gen: row, file: rows.csv}, "
        "big: {gen: row, file: rows.csv, where: size > 1}}",
    )
    first = load(tmp_path, text)
    assert len(reads) == 1
    # A file that has changed is read again
    rows.write_text("name,size\nc,3\n", encoding="utf-8")
    second = load(tmp_path, text)
    assert len(reads) == 2
    for app, names in ((first, {"a", "b"}), (second, {"c"})):
        found = [value for *_, value in events_of(app, 30) if value and "one" in value]
        assert {value["one"]["name"] for value in found if value["one"]} == names
        assert {value["big"]["size"] for value in found if value["big"]} <= {2, 3}


def test_a_group_that_reads_no_branch_does_not_go_through_them(tmp_path, monkeypatch):
    app = load(
        tmp_path,
        """
simulation: {sim_id: S, factor: 0, random_seed: 1}
arrivals: {jobs: {initial: 1, spawn: hold}}
tasks:
  hold:
    wait:
      all:
        parts:
          each: {gen: expr, expr: "[k for k in range(400)]"}
          group: {when: done_count >= 300}
          branch: {timeout: {after: each.value + 1}}
    payload: {e: went}
""",
    )
    read = []
    real = task_module._branch_value
    monkeypatch.setattr(
        task_module, "_branch_value", lambda event: read.append(1) or real(event)
    )
    assert [at for at, *_ in events_of(app, 500)][-1] == 300
    assert len(read) < 1000


def test_many_kept_resources_do_not_slow_the_load(tmp_path):
    """Each of 24 resources is seized or not, so the sets of those held double at each
    step; the warning about two orders is still given."""
    names = [f"r{n}" for n in range(24)]
    resources = "".join(f"  {name}: {{current_cap: 1}}\n" for name in names)
    tasks = "".join(
        f"  t{n}: {{payload: {{n: {n}}}, next: {{weights: {{s{n}: 1, t{n + 1}: 1}}}}}}\n"
        f"  s{n}: {{seize: {name}, payload: {{n: {n}}}, next: t{n + 1}}}\n"
        for n, name in enumerate(names)
    )
    begun = time.monotonic()
    app = load(
        tmp_path,
        "simulation: {sim_id: S, factor: 0, random_seed: 1}\n"
        f"resources:\n{resources}"
        "arrivals: {jobs: {initial: 1, spawn: t0}}\n"
        f"tasks:\n{tasks}  t24: {{payload: {{e: end}}}}\n",
    )
    app.run(until=1)
    assert time.monotonic() - begun < 20


def nested(levels):
    branch = "{timeout: 1}"
    for n in range(levels):
        branch = f"{{at_least: 1, of: {{a{n}: {branch}, b{n}: {{timeout: 2}}}}}}"
    return f"{SHOP % ''}\n".replace(
        "payload: {e: packed}", f"wait: {branch}, payload: {{e: packed}}"
    )


def test_groups_inside_groups_are_checked_once(tmp_path):
    begun = time.monotonic()
    load(tmp_path, nested(18))
    assert time.monotonic() - begun < 20


def test_a_start_time_too_far_away_is_an_error_of_the_file(tmp_path):
    with pytest.raises(BlueprintError, match="model.yaml"):
        load(tmp_path, SHOP % ", go_live_at: -1000000000d")


def test_a_model_is_loaded_once_for_its_check(tmp_path, monkeypatch):
    path = tmp_path / "model.yaml"
    path.write_text(SHOP % "" + "run: {until: 5 min}\n", encoding="utf-8")
    loads = []
    build = sys.modules["desflow.blueprint.build"]
    real = build.load_blueprint
    monkeypatch.setattr(
        build, "load_blueprint", lambda *a, **k: loads.append(1) or real(*a, **k)
    )
    found = model_check.check_model(path)
    assert found.run is not None and found.run.until == 300
    assert loads == [1]


# The command line against a server


def test_a_wait_goes_on_when_the_server_is_away_for_a_moment(monkeypatch, capsys):
    client = _client.Client.__new__(_client.Client)
    answers = [_client._AwayError("no server answers"), {"status": "completed"}]

    def ask(self, method, path, **query):
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    monkeypatch.setattr(_client.Client, "__call__", ask)
    monkeypatch.setattr(_client.time, "sleep", lambda _: None)
    found = client.wait("/runs/1", lambda one: one["status"] == "completed", 1)
    assert found == {"status": "completed"}
    assert "asking again for 5 minutes" in capsys.readouterr().err


def _registries(monkeypatch, folder, text):
    """How many registries a load builds to check paths, and the model."""
    built = []
    for module in ("desflow.blueprint.build", "desflow.blueprint.agent_blocks"):
        module = importlib.import_module(module)
        real = module.scratch_registry
        monkeypatch.setattr(
            module,
            "scratch_registry",
            lambda context, real=real: built.append(1) or real(context),
        )
    load(folder, text)
    return len(built)


def test_a_load_builds_no_registry_for_a_task_that_sets_no_path(tmp_path, monkeypatch):
    tasks = "".join(
        f"  more{number}: {{service: packing, payload: {{e: x}}}}\n"
        for number in range(30)
    )
    text = (SHOP % "").replace(
        "tasks: {pack: {service: packing, resource: packer, payload: {e: packed}}}",
        "tasks:\n  pack: {service: packing, resource: packer, payload: {e: packed}}\n"
        + tasks,
    )
    few = _registries(monkeypatch, tmp_path, SHOP % "")
    assert _registries(monkeypatch, tmp_path, text) == few
