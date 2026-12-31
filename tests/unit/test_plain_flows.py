"""A flow through plain tasks gives the same records in the compact generator of
`builder/plain.py` as in `TaskRun`, also when something unusual happens part way."""

import time
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, Tuple

import numpy as np
import pytest

import desflow.builder.plain as plain
from desflow import SimulationContext
from desflow.builder.task import NO_RECORD
from desflow.core import environment
from desflow.values import Template, generator
from tests.conformance.harness import Outcome, run_builder, run_yaml_text

HEAD = """
simulation: {sim_id: Shop, random_seed: 7, factor: 0}
"""

# Two stations, an attribute, a weight that is drawn and a route by condition
SHOP = (
    HEAD
    + """
resources:
  packer: {current_cap: 1, max_cap: 5}
  courier: {current_cap: 2, max_cap: 5}
services:
  packing: {dist: exponential, rate: 1}
  delivery: {dist: exponential, rate: 0.5}
arrivals:
  orders:
    dist: exponential
    rate: 1.2
    attributes: {amount: {gen: uniform, low: 1, high: 100}, lines: [1, 2]}
    spawn: pack
tasks:
  pack:
    service: packing
    resource: packer
    payload: {event: packed, weight: {gen: uniform, low: 1, high: 5}}
    next: %s
  ship:
    service: delivery
    resource: courier
    payload: {event: shipped, amount: "{{ attr.amount }}", weight: "{{ payload.weight }}"}
  refuse:
    payload: {event: refused}
%s
run: {until: 200}
"""
)
ROUTES = {
    "condition": "{when: [{condition: 'attr.amount > 40 and payload.weight < 4', task: ship}], default: refuse}",
    "weights": "{weights: {ship: 60, refuse: 40}}",
    "name": "ship",
}
CHANGES = {
    "nothing": "",
    "capacity": "scenario:\n  - {at: 50, path: Shop.resources.packer.current_cap, value: 3}\n"
    "  - {at: 90, path: Shop.resources.packer.current_cap, value: 0}\n"
    "  - {at: 120, path: Shop.resources.packer.current_cap, value: 2}",
    "queue_limit": "scenario:\n  - {at: 60, path: Shop.service.packing.rate, value: 0.2}",
    "minimal": "stats: minimal",
    "stats": "stats: basic",
    "all": "stats: all",
}


def comparable(outcome: Outcome) -> Tuple[List[Dict[str, Any]], str, Any]:
    records = [
        {k: v for k, v in record.items() if k != "timestamp"}
        for record in outcome.records
    ]
    return records, type(outcome.error).__name__ + str(outcome.error), outcome.value


@pytest.fixture
def both(monkeypatch: pytest.MonkeyPatch) -> Callable[..., Outcome]:
    """Runs a model both ways, and gives the outcome when the two agree."""
    # A run waits half a second at its end for sinks that close a file, which the sink
    # of these tests does not. With more than a thousand of them, that is most of their
    # time
    short = SimpleNamespace(**vars(time))
    short.sleep = lambda seconds: time.sleep(min(seconds, 0.01))
    monkeypatch.setattr(environment, "time", short)

    def compare(run: Callable[[], Outcome], used: bool = True) -> Outcome:
        flows: List[str] = []
        made = plain.PlainFlow.starting

        def counted(given: Any, task: Any, entity: Any) -> Any:
            flows.append(task.name)
            return made(given, task, entity)

        with monkeypatch.context() as patch:
            patch.setattr(plain.PlainFlow, "starting", counted)
            compact = run()
        with monkeypatch.context() as patch:
            patch.setattr(plain, "_is_plain", lambda spec, parts: False)
            whole = run()
        assert bool(flows) is used
        assert whole.records
        found, expected = comparable(compact), comparable(whole)
        for number, pair in enumerate(zip(found[0], expected[0])):
            assert pair[0] == pair[1], f"record {number}"
        assert len(found[0]) == len(expected[0])
        assert found[1:] == expected[1:]
        return compact

    return compare


@pytest.mark.parametrize("change", list(CHANGES))
@pytest.mark.parametrize("route", list(ROUTES))
def test_a_blueprint_gives_the_same_records(
    both: Callable[..., Outcome], tmp_path: Any, route: str, change: str
) -> None:
    text = SHOP % (ROUTES[route], CHANGES[change])
    if change == "queue_limit":
        text = text.replace(
            "packer: {current_cap: 1, max_cap: 5}",
            "packer: {current_cap: 1, max_cap: 5, queue_limit: 2}",
        )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    if change == "queue_limit":
        assert "balked" in str(outcome.records)


@pytest.mark.parametrize("work", ["interrupt", "finish"])
def test_breakdowns_give_the_same_records(
    both: Callable[..., Outcome], tmp_path: Any, work: str
) -> None:
    text = (SHOP % (ROUTES["name"], "stats: all")).replace(
        "packer: {current_cap: 1, max_cap: 5}",
        "packer: {current_cap: 2, max_cap: 5, breakdown: {time_to_failure: "
        "{dist: exponential, rate: 0.1}, repair: {dist: exponential, rate: 0.5}, "
        f"work: {work}}}}}",
    )
    assert both(lambda: run_yaml_text(tmp_path, text, {})).error is None


def shop(**keys: Any) -> SimulationContext:
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
    number = generator({"gen": "integer", "bounds": [1, 3]})
    app.add_resource("packer", current_cap=1, max_cap=5, **keys)
    app.add_service("packing", dist="exponential", rate=1.0)
    app.add_arrival(
        "orders", "exponential", rate=1.1, spawn="pack", attributes={"n": number}
    )
    return app


def outcome_of(app: SimulationContext, policy: str = "stop") -> Outcome:
    result = run_builder(app, 60, raises=True, on_unhandled_failure=policy)
    assert isinstance(result, Outcome)
    return result


def raises_at(instance: int) -> Callable[[Any], Dict[str, Any]]:
    def pack(task_id: Any) -> Dict[str, Any]:
        if task_id == instance:
            raise ValueError("no box")
        return {"id": task_id}

    return pack


def silent_at(instance: int) -> Callable[[Any], Any]:
    return lambda task_id: NO_RECORD if task_id == instance else {"id": task_id}


def previous(task_id: Any) -> Template:
    return Template({"id": task_id, "count": {"gen": "sequence"}}, name="tasks.pack")


@pytest.mark.parametrize("policy", ["stop", "continue"])
@pytest.mark.parametrize(
    "function", [raises_at(5), silent_at(5), previous], ids=["error", "silent", "made"]
)
def test_a_function_gives_the_same_records(
    both: Callable[..., Outcome], function: Callable[[Any], Any], policy: str
) -> None:
    def run() -> Outcome:
        app = shop()
        app.with_stats("all")

        def pack(task_id: Any) -> Any:
            return function(task_id)

        app.task(resource_id="packer", service_id="packing", next="ship")(pack)

        @app.task(service_id="packing")
        def ship(task_id: Any, entity: Any, upstream: Any) -> Dict[str, Any]:
            return {"n": entity.attributes["n"], "from": upstream.task_id}

        return outcome_of(app, policy)

    both(run)


def fails_at_five(entity: Any) -> str:
    if entity.key == "orders-5":
        raise ValueError("no route")
    return "ship"


@pytest.mark.parametrize("policy", ["stop", "continue"])
@pytest.mark.parametrize(
    "route",
    [fails_at_five, lambda entity: "nowhere", lambda entity: "pack"],
    ids=["error", "unknown", "loop"],
)
def test_a_route_gives_the_same_records(
    both: Callable[..., Outcome], route: Callable[[Any], Any], policy: str
) -> None:
    def run() -> Outcome:
        app = shop()

        @app.task(next=route)
        def pack(task_id: Any) -> Dict[str, Any]:
            return {"id": task_id}

        @app.task()
        def ship(task_id: Any) -> Dict[str, Any]:
            return {"id": task_id}

        return outcome_of(app, policy)

    both(run)


@pytest.mark.parametrize("policy", ["stop", "continue"])
def test_an_interrupt_gives_the_same_records(
    both: Callable[..., Outcome], policy: str
) -> None:
    """Instances are interrupted while they wait for the packer and while they are
    served."""

    def run() -> Outcome:
        app = shop()
        app.with_stats("all")

        @app.task(resource_id="packer", service_id="packing")
        def pack(task_id: Any) -> Dict[str, Any]:
            return {"id": task_id}

        @app.add_process
        def stopper(context: SimulationContext) -> Any:
            for _ in range(12):
                yield context.env.timeout(3.3)
                context.interrupt("pack", "attr.n == 1", cause="recall")

        return outcome_of(app, policy)

    outcome = both(run)
    assert "interrupted" in str(outcome.records) or outcome.error is not None


def test_a_plain_task_before_one_that_is_not(
    both: Callable[..., Outcome], tmp_path: Any
) -> None:
    text = (
        SHOP % (ROUTES["name"], "containers: {box: {max_cap: 500, level: 500}}")
    ).replace(
        "    resource: courier\n",
        "    resource: courier\n    get: {container: box, amount: 1}\n",
    )
    assert both(lambda: run_yaml_text(tmp_path, text, {})).error is None


@pytest.mark.parametrize("first", [3.0, 40.5])
def test_a_list_of_running_instances_made_late_has_all_in_order(
    both: Callable[..., Outcome], first: float
) -> None:
    """The instances are listed by task from the first time one asks. An interrupt then
    reaches the same ones, in the order they started, as when all were listed."""

    def run() -> Outcome:
        app = SimulationContext("Shop", factor=0, random_seed=3)
        app.add_resource("packer", current_cap=2, max_cap=2)
        app.add_service("packing", dist="exponential", rate=0.5)
        app.add_service("shipping", dist="exponential", rate=0.2)
        app.add_arrival("orders", "exponential", rate=0.8, spawn="pack")

        @app.task(resource_id="packer", service_id="packing", next=lambda up: "ship")
        def pack(task_id: int) -> Dict[str, Any]:
            return {"packed": task_id}

        @app.task(service_id="shipping")
        def ship(task_id: int) -> Dict[str, Any]:
            return {"shipped": task_id}

        @app.add_process
        def stop_some(context: SimulationContext) -> Any:
            yield context.env.timeout(first)
            for _ in range(3):
                for task in ("ship", "pack"):
                    listed = [run.task_id for run in context._run.running.get(task, ())]
                    assert listed == sorted(listed)
                    count = context.interrupt(task, cause="stop")
                    assert count == len(listed)
                    context.env.publish_event("stop", {"task": task, "ids": listed})
                yield context.env.timeout(20.0)

        return run_builder(app, 100, raises=True)  # type: ignore[return-value]

    stops = [r["value"] for r in both(run).records if r["key"] == "stop"]
    assert len(stops) == 6 and max(len(stop["ids"]) for stop in stops) > 3


def test_a_payload_reads_the_attributes_that_its_function_replaced(
    both: Callable[..., Outcome],
) -> None:
    def run() -> Outcome:
        app = SimulationContext("Shop", factor=0)
        app.add_arrival(
            "orders", "constant", value=1, spawn="pack", attributes={"x": 1}
        )
        read = {"v": {"gen": "expr", "expr": "attr.x"}}
        packed, shipped = Template(read), Template(read)

        @app.task(next="ship")
        def pack(task_id: int) -> Any:
            return packed

        @app.task()
        def ship(task_id: int, entity: Any) -> Any:
            entity.attributes = {"x": 2}
            return shipped

        return run_builder(app, 1.5, raises=True)  # type: ignore[return-value]

    events = [r for r in both(run).records if r["stream_type"] == "event"]
    assert [r["value"]["v"] for r in events if "v" in r["value"]] == [1, 2]


@pytest.mark.parametrize("name", ["note", "town"])
def test_a_payload_of_attributes_alone_is_the_same_both_ways(both, tmp_path, name):
    """It reads the entity itself in place of a scope. A list is copied for each task, a
    null is a value, and an attribute that is missing is named."""
    model = (
        HEAD
        + """
arrivals:
  orders:
    dist: constant
    value: 1
    max_events: 2
    attributes: {amount: 5, lines: [1, 2], note: null}
    spawn: pack
tasks:
  pack:
    payload: {amount: {gen: attr, name: amount}, lines: {gen: attr, name: lines}}
    next: ship
  ship:
    payload: {lines: {gen: attr, name: lines}, last: {gen: attr, name: %s}}
run: {until: 10}
"""
        % name
    )
    outcome = both(lambda: run_yaml_text(tmp_path, model, {}))
    if name == "town":
        assert "the entity has no attribute 'town'" in str(outcome.error)
        return
    values = [r["value"] for r in outcome.records if r["stream_type"] == "event"]
    assert values[:2] == [
        {"amount": 5, "lines": [1, 2]},
        {"lines": [1, 2], "last": None},
    ]
    assert values[0]["lines"] is not values[1]["lines"]


@pytest.mark.parametrize(
    "given, written",
    [
        (float("nan"), None),
        (float("inf"), None),
        (True, True),
        (np.float64(2.5), 2.5),
        (2.5, 2.5),
        ({"deep": float("nan")}, {"deep": None}),
    ],
    ids=["nan", "infinity", "boolean", "numpy", "float", "mapping"],
)
def test_a_carried_value_is_written_as_json_both_ways(
    both: Callable[..., Outcome], given: Any, written: Any
) -> None:
    """A template is known before the run, so only the fields that can hold something
    else than a JSON value are looked at."""
    payload = {
        "carried": {"gen": "attr", "name": "carried"},
        "size": {"gen": "attr", "name": "size"},
        "weight": {"gen": "uniform", "low": 1, "high": 5},
        "colour": {"gen": "one_of", "choices": ["red", None, 3], "null_rate": 0.5},
        "fragile": {"gen": "boolean", "p": 0.5},
    }

    def run() -> Outcome:
        app = SimulationContext("Shop", factor=0, random_seed=7)
        size = generator({"gen": "integer", "bounds": [1, 9]})
        app.add_arrival(
            "orders",
            dist="constant",
            value=1,
            max_events=2,
            attributes={"carried": given, "size": size},
            spawn="pack",
        )
        packed = Template({**payload, "caf\u00e9": "a name that is not ASCII"})
        shipped = Template(payload)

        @app.task(next="ship")
        def pack(task_id: int) -> Any:
            return packed

        @app.task()
        def ship(task_id: int) -> Any:
            return shipped

        return run_builder(app, 10, raises=True)  # type: ignore[return-value]

    values = [r["value"] for r in both(run).records if r["stream_type"] == "event"]
    carried = [value["carried"] for value in values]
    assert carried == [written] * 4
    # True equals 1, and is written in another way
    assert {type(value) for value in carried} == {type(written)}


# The orders come one after another through an instant task. The first is begun by SimPy,
# so what these ask from the second one on is asked while no process runs the flow
INSTANT = """
simulation: {sim_id: Shop, random_seed: 7, factor: 0}
arrivals: {orders: {dist: constant, value: 3, spawn: a}}
run: {until: 20}
tasks:
"""
COUNTS = {
    "the running instances of the next task": """
  a:
    payload: {event: a}
    next: {when: [{condition: "t > 4 and running(b) < 1", task: b}], default: c}
  b: {service_time: 5, payload: {event: b}}
  c: {service_time: 1, payload: {event: c}}
""",
    "itself in its payload": """
  a: {payload: {n: {gen: expr, expr: "running(a) if t > 4 else 0"}}, next: b}
  b: {service_time: 5, payload: {n: {gen: expr, expr: "running(b)"}}}
""",
    "itself in its rule": """
  a:
    payload: {event: a}
    next: {when: [{condition: "t > 4 and running(a) > 0", task: b}], default: c}
  b: {service_time: 5, payload: {event: b}}
  c: {service_time: 1, payload: {event: c}}
""",
    "itself after another": """
  a: {payload: {event: a}, next: b}
  b: {payload: {n: {gen: expr, expr: "running(b) if t > 4 else 0"}}, next: c}
  c: {service_time: 5, payload: {event: c}}
""",
}


@pytest.mark.parametrize("what", list(COUNTS))
def test_an_instant_task_counts(
    both: Callable[..., Outcome], tmp_path: Any, what: str
) -> None:
    assert (
        both(lambda: run_yaml_text(tmp_path, INSTANT + COUNTS[what], {})).error is None
    )


def test_a_signal_fires_once_when_the_rest_of_the_work_fails(
    both: Callable[..., Outcome], tmp_path: Any
) -> None:
    text = (
        INSTANT
        + """
  a: {signal: go, payload: {event: a}, spawn: {task: c, count: attr.none}, on_fail: c}
  c: {payload: {event: c, n: {gen: expr, expr: signal.go.count}}}
signals: {go: {}}
"""
    )
    both(lambda: run_yaml_text(tmp_path, text, {}))


def test_a_flow_that_goes_on_names_its_process_after_the_task(
    both: Callable[..., Outcome],
) -> None:
    def run() -> Outcome:
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        app.add_variable("seen", 0)
        app.add_arrival("orders", dist="constant", value=3, spawn="a")

        @app.task(next="b")
        def a(task_id: int) -> Dict[str, Any]:
            return {"event": "a"}

        @app.task(on=[{"path": "Shop.variables.seen", "value": 1}])
        def b(task_id: int) -> Dict[str, Any]:
            return {"process": app.env.active_process.name}

        return outcome_of(app)

    found = both(run)
    assert found.error is None
    assert {r["value"]["process"] for r in found.records if r["task"] == "b"} == {"b"}


def test_a_change_of_what_a_child_flow_gave_leaves_its_record(
    both: Callable[..., Outcome],
) -> None:
    def run() -> Outcome:
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=3)
        app.add_arrival("orders", dist="constant", value=3, spawn="a")

        @app.task(wait={"task": "b"})
        def a(task_id: int, wait: Any) -> Dict[str, Any]:
            wait["b"]["value"]["n"] = "changed"
            return {"event": "a"}

        @app.task(service_time=1)
        def b(task_id: int) -> Dict[str, Any]:
            return {"n": 1}

        return outcome_of(app)

    found = both(run)
    assert found.error is None
    values = [r["value"] for r in found.records if r["task"] == "b"]
    assert {"n": 1} in values and {"n": "changed"} not in values
