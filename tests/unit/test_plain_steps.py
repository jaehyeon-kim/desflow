"""A task with more keys than a queue and a service gives the same records in
`builder/steps.py` as in `TaskRun`, also when something unusual happens part way."""

from typing import Any, Callable, Dict, List

import pytest

import desflow.builder.plain as plain
from desflow import SimulationContext
from desflow.builder.task import NO_RECORD
from desflow.builder.tasks import constant_of, reads_arguments_alone
from desflow.values import Template, generator
from tests.conformance.harness import Outcome, run_builder, run_yaml_text
from tests.unit.test_plain_flows import both  # noqa: F401

SHOP = """
simulation: {{sim_id: Shop, random_seed: 7, factor: 0}}
stats: all
resources:
  packer: {{current_cap: 2, max_cap: 5{packer}}}
  bench: {{current_cap: 1, max_cap: 5, queue: priority}}
  team: {{units: {{ana: {{speed: 1.25}}, ben: {{speed: 0.8}}}}}}
stores: {{shelf: {{current_cap: 3, max_cap: 3}}}}
containers: {{tank: {{current_cap: 20, max_cap: 20, level: 10}}}}
services: {{packing: {{dist: exponential, rate: 1}}}}
signals: {{done: {{once: false}}, van: {{once: false}}}}
arrivals:
  orders:
    dist: exponential
    rate: 1.2
    attributes: {{size: {{gen: uniform, low: 1, high: 4}}, rank: {{gen: integer, bounds: [1, 3]}}}}
    spawn: pack
  supplies: {{dist: exponential, rate: 0.9, spawn: supply}}
  vans: {{dist: constant, value: 3.7, spawn: leaves}}
  extras: {{dist: constant, value: 7, spawn: extra, active: false}}
tasks:
  pack:
    {keys}
    {payload}
    next: check
  check:
    payload: {{event: checked, size: "{{{{ attr.size }}}}"}}
    next: {{when: [{{condition: attr.size > 2, task: ship}}]}}
  ship: {{service: packing, payload: {{event: shipped}}}}
  leave: {{payload: {{event: left}}}}
  supply: {{put: {{store: shelf}}, payload: {{event: made, id: {{gen: sequence}}}}}}
  fill: {{put: {{container: tank, amount: 1}}, payload: {{event: filled}}}}
  extra: {{payload: {{event: extra}}}}
  leaves: {{signal: van, payload: {{event: van}}}}
  look:
    resource: bench
    service_time: 0.4
    payload: {{event: looked, size: "{{{{ attr.size }}}}"}}
    next: {{when: [{{condition: attr.size > 2, task: note}}]}}
  note: {{payload: {{event: noted}}}}
scenario:
{steps}
run: {{until: 120}}
"""
PAYLOAD = "payload: {event: packed, weight: {gen: uniform, low: 1, high: 5}}"
KEYS = {
    "constant time": "{service_time: 1.5, resource: packer}",
    "time of an expression": "{service_time: attr.size * 0.5, resource: packer}",
    "time of a var": "{vars: {hours: {gen: uniform, low: 0, high: 2}}, service_time: hours, resource: packer}",
    "time of a generator": "{service_time: {gen: normal, mean: 1, std: 0.1}, resource: packer}",
    "time without a resource": "{service_time: 1}",
    "two resources": "{service: packing, resource: [packer, bench]}",
    "patience": "{service: packing, resource: packer, patience: 0.7}",
    "drawn patience": "{service: packing, resource: [packer, bench], patience: {gen: uniform, low: 0, high: 2}, on_renege: leave}",
    "patience by expression": "{service: packing, resource: packer, patience: attr.size / 4}",
    "get from a store": "{get: {store: shelf}, service: packing, resource: packer}",
    "get alone": "{get: {store: shelf}}",
    "get with patience": "{get: {store: shelf}, service_time: 0.5, resource: packer, patience: 1.2}",
    "get an amount": "{get: {container: tank, amount: attr.size}, service_time: 0.2, spawn: {task: fill, count: 2}}",
    "put in a store": "{put: {store: shelf}, service: packing, resource: packer}",
    "put an item": "{put: {store: shelf, item: {gen: attr, name: rank}}, service_time: 0.5, resource: packer}",
    "wait": "{wait: {timeout: 0.8}, service: packing, resource: packer}",
    "wait for a signal": "{wait: {signal: van}, service: packing, resource: packer}",
    "wait for any": "{wait: {any: {van: {signal: van}, limit: {timeout: 2}}}, service_time: 0.5, resource: packer}",
    "wait for all": "{wait: {all: {van: {signal: van}, limit: {timeout: attr.size}}}}",
    "drawn wait": "{wait: {timeout: {gen: uniform, low: 0, high: 2}}, service_time: 0.5, resource: packer}",
    "wait by expression": "{wait: {timeout: attr.size}}",
    "keep": "{service: packing, resource: [packer, bench], keep: [packer]}",
    "set": "{service: packing, resource: packer, set: {size: 3}}",
    "set a draw": "{service_time: 1, resource: packer, set: {size: {gen: uniform, low: 1, high: 4}}}",
    "spawn": "{service: packing, resource: packer, spawn: {task: fill, count: 2, after: 1}}",
    "signal": "{service: packing, signal: done, activate: [extras]}",
    "units": "{service: packing, resource: team}",
    "rank": "{service: packing, resource: packer, priority: attr.rank}",
    "constant time and keep": "{service_time: 1, resource: packer, keep: [packer]}",
    "keys that are not ASCII": "{service_time: 1, resource: packer, set: {größe: 3}}",
    "wait for a unit": "{wait: {request: packer}, service_time: 0.5}",
    "wait for a unit and one more": "{wait: {request: packer}, service_time: 0.5, resource: bench}",
    "wait for any unit": "{wait: {any: {a: {request: packer}, b: {request: bench}, limit: {timeout: 1.5}}}, service_time: 0.9}",
    "wait for all units": "{wait: {all: {a: {request: packer}, b: {request: {resource: bench, priority: 1, preempt: false}}}}, service_time: 0.4}",
    "wait for a named unit": "{wait: {any: {a: {request: team}, limit: {timeout: 2}}}, service_time: 1}",
    "child": "{wait: {task: look}, service_time: 0.3, resource: packer}",
    "child alone": "{wait: {task: look}}",
    "child or a time": "{wait: {any: {look: {task: look}, limit: {timeout: 0.5}}}, service_time: 0.3}",
    "children": "{wait: {all: {look: {task: look}, note: {task: note}, unit: {request: packer}}}}",
    "batch": "{batch: {size: 3}, service: packing, resource: packer}",
    "batch with a timeout": "{batch: {size: 4, timeout: 1.5, started: service}, service: packing, resource: packer}",
    "batch without a resource": "{batch: {size: 2, timeout: 2}, service_time: 0.5}",
    "batch alone": "{batch: {size: 2}}",
    "batch of one": "{batch: {size: 1}, service: packing, resource: packer}",
    "batch on a named unit": "{batch: {size: 2.5, timeout: 1}, service: packing, resource: team}",
    "batch and put": "{batch: {size: 2, timeout: 2}, service_time: 0.2, resource: packer, keep: [packer], put: {store: shelf}, get: null}",
    "batch and vars": "{batch: {size: 2, timeout: 2}, service_time: 0.2, resource: packer, vars: {a: {gen: uniform, low: 0, high: 1}}}",
}
# What a function or `plain.py` alone does, with nothing of `MoreSteps`
IN_THE_FLOW = (
    "set",
    "set a draw",
    "spawn",
    "signal",
    "constant time",
    "time without a resource",
    "keep",
    "constant time and keep",
    "keys that are not ASCII",
)
STEPS = {
    "nothing": "  - {at: 200, record: {none: here}}",
    "capacity": "  - {at: 30, path: Shop.resources.packer.current_cap, value: 0}\n"
    "  - {at: 45, path: Shop.resources.packer.current_cap, value: 3}\n"
    "  - {at: 70, path: Shop.resources.bench.current_cap, value: 3}",
    "interrupts": "\n".join(
        f"  - {{at: {at}, interrupt: {{task: pack, cause: recall}}}}"
        for at in (3.3, 9.1, 14.7, 22.2, 22.2, 31.9, 47.5, 60.1, 75.8, 93.4, 101.6)
    ),
    "interrupts of a child": "\n".join(
        f"  - {{at: {at}, interrupt: {{task: look, cause: recall}}}}"
        for at in (3.3, 9.1, 14.7, 22.2, 31.9, 47.5, 60.1, 75.8)
    ),
}
BREAKS = (
    ", breakdown: {time_to_failure: {dist: exponential, rate: 0.1}, "
    "repair: {dist: exponential, rate: 0.5}}"
)


def model(
    keys: str, steps: str = "nothing", packer: str = "", payload: str = PAYLOAD
) -> str:
    # The keys as a flow mapping, merged with the payload and the route below them
    return SHOP.format(
        packer=packer, keys=f"<<: {keys}", payload=payload, steps=STEPS[steps]
    )


@pytest.mark.parametrize("steps", ["nothing", "capacity", "interrupts"])
@pytest.mark.parametrize("keys", list(KEYS))
def test_a_key_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    steps: str,
) -> None:
    ranked = ", queue: priority, preempt: true" if keys == "rank" else ""
    text = model(KEYS[keys], steps, ranked)
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    if steps == "interrupts" and keys not in ("get alone", "batch alone"):
        assert "'interrupted'" in str(outcome.records)
    if "patience" in keys:
        assert "'reneged'" in str(outcome.records)


TIES = {
    "any of nothing": "{wait: {any: {}}}",
    "all of nothing": "{wait: {all: {}}, service_time: 0.5, resource: packer}",
    "no time": "{wait: {timeout: 0}, service_time: 0, resource: packer}",
}


@pytest.mark.parametrize("keys", [*KEYS, *TIES])
def test_entities_of_one_moment_keep_their_order(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
) -> None:
    ranked = ", queue: priority, preempt: true" if keys == "rank" else ""
    text = model({**KEYS, **TIES}[keys], packer=ranked)
    text = text.replace("    rate: 1.2\n", "    rate: 1.2\n    initial: 4\n")
    assert "initial: 4" in text
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None


@pytest.mark.parametrize("policy", ["resume", "restart", "abandon"])
@pytest.mark.parametrize(
    "keys",
    ["time of a var", "drawn patience", "get with patience", "put an item", "drawn wait",
     "wait for a unit", "wait for any unit", "wait for all units", "child", "child or a time",
     "children", "batch", "batch with a timeout", "batch on a named unit"],
)  # fmt: skip
def test_a_breakdown_and_an_interrupt_give_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    policy: str,
) -> None:
    more = f", on_interrupt: {policy}"
    if policy == "abandon":
        more += ", on_interrupt_next: leave"
    text = model(KEYS[keys][:-1] + more + "}", "interrupts", BREAKS)
    assert both(lambda: run_yaml_text(tmp_path, text, {})).error is None


@pytest.mark.parametrize(
    "keys",
    ["two resources", "wait", "patience", "get from a store", "keep", "batch",
     "batch with a timeout", "wait for a unit and one more"],
)  # fmt: skip
def test_a_full_line_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
) -> None:
    text = model(KEYS[keys][:-1] + ", on_balk: leave}", packer=", queue_limit: 1")
    text = text.replace(
        "bench: {current_cap: 1, max_cap: 5, queue: priority}",
        "bench: {current_cap: 1, max_cap: 5, queue: priority, queue_limit: 0}",
    )
    if "batch" in keys:  # few of them ask, so the line has to be short
        text = text.replace(
            "packer: {current_cap: 2, max_cap: 5, queue_limit: 1}",
            "packer: {current_cap: 1, max_cap: 5, queue_limit: 0}",
        )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None and "'balked'" in str(outcome.records)


# Each fails for some of the orders, whose size is 1 to 4
FAILURES = {
    "service time": "{service_time: 2 - attr.size, resource: packer}",
    "var": "{vars: {a: 1, b: {gen: expr, expr: 1 / (attr.rank - 2)}}, service: packing}",
    "finish var": "{vars: {a: 1}, finish_vars: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}, service: packing}",
    "var of the time": "{vars: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}, service_time: b * b, resource: packer}",
    "wait": "{wait: {timeout: 3 - attr.size}}",
    "amount": "{get: {container: tank, amount: attr.size - 2}, service_time: 0.1, resource: packer}",
    "put amount": "{put: {container: tank, amount: attr.size - 2}, service_time: 0.1, resource: packer}",
    "priority": "{service: packing, resource: packer, priority: attr.missing}",
    "patience": "{service: packing, resource: packer, patience: 2 - attr.size}",
    "set": "{service: packing, resource: packer, set: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}}",
    "set after a signal": "{service: packing, signal: done, set: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}}",
    "spawn": "{service: packing, resource: packer, spawn: {task: fill, count: attr.missing}}",
    "batch": "{batch: {size: 3}, service: packing, resource: packer, finish_vars: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}}",
    "set after a batch": "{batch: {size: 3}, service: packing, set: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}}",
}


@pytest.mark.parametrize("way", ["stop", "continue", "on_fail"])
@pytest.mark.parametrize("keys", list(FAILURES))
def test_a_failure_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    way: str,
) -> None:
    given = FAILURES[keys][:-1] + (", on_fail: leave}" if way == "on_fail" else "}")
    ranked = ", queue: priority" if keys == "priority" else ""
    text = model(given, packer=ranked)
    if way == "continue":
        text = text.replace(
            "until: 120}", "until: 120, on_unhandled_failure: continue}"
        )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    if way == "stop":
        assert outcome.error is not None
    else:
        assert "'failed'" in str(outcome.records)


@pytest.mark.parametrize(
    "keys, payload",
    [
        ("units", "{by: {gen: expr, expr: unit.name}, speed: {gen: expr, expr: unit.speed}}"),
        ("get from a store", "{id: {gen: expr, expr: item.id}, of: {gen: expr, expr: process.name}}"),
        ("wait", "{waited: {gen: expr, expr: wait.timeout.done}, at: {gen: expr, expr: t}}"),
        ("time of a var", "{hours: {gen: var, name: hours}, twice: {gen: expr, expr: hours * 2}}"),
        ("two resources", "{busy: {gen: expr, expr: users.packer}, id: {gen: uuid, unique: true}}"),
        ("patience", "null"),
        ("get alone", "{event: packed}"),
        ("batch on a named unit", "{by: {gen: expr, expr: unit.name}}"),
        ("batch", "null"),
        ("batch with a timeout", "{größe: 1, event: packed}"),
        ("wait for a named unit", "{by: {gen: expr, expr: wait.a.done}, speed: {gen: expr, expr: 'unit.speed if wait.a.done else 0'}}"),
        ("child or a time", "{looked: {gen: expr, expr: wait.look.done}, late: {gen: expr, expr: wait.limit.done}}"),
        ("children", "{done: {gen: expr, expr: wait.look.done and wait.unit.done}}"),
    ],
)  # fmt: skip
def test_a_payload_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    payload: str,
) -> None:
    text = model(KEYS[keys], "interrupts", payload=f"payload: {payload}")
    assert both(lambda: run_yaml_text(tmp_path, text, {})).error is None


def test_vars_see_the_ones_before_them(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
) -> None:
    keys = (
        "{vars: {a: {gen: integer, bounds: [1, 9]}, b: {gen: expr, expr: a + users.packer}, "
        'c: {gen: expr, expr: "[x + b for x in [a, b]]"}}, '
        "finish_vars: {d: {gen: expr, expr: 'a + b + c[1]'}}, service: packing, resource: packer}"
    )
    payload = (
        "payload: {a: {gen: var, name: a}, b: {gen: var, name: b}, c: {gen: var, name: c}, "
        "d: {gen: var, name: d}}"
    )
    outcome = both(lambda: run_yaml_text(tmp_path, model(keys, payload=payload), {}))
    values = [r["value"] for r in outcome.records if r.get("task") == "pack"]
    values = [value for value in values if "d" in value]
    assert len(values) > 20
    for value in values:
        assert value["c"] == [value["a"] + value["b"], 2 * value["b"]]
        assert value["d"] == value["a"] + value["b"] + 2 * value["b"]


def function_of(name: str) -> Callable[..., Any]:
    made = Template({"id": {"gen": "sequence"}}, name="tasks.pack")

    def reads(task_id: Any, entity: Any, item: Any, wait: Any) -> Dict[str, Any]:
        return {"key": entity.key, "item": item, "waited": wait["timeout"]["done"]}

    def silent(task_id: Any) -> Any:
        return NO_RECORD if task_id % 3 == 0 else {"id": task_id}

    def bound(task_id: Any, entity: Any) -> Any:
        return made.bind(more=entity.key) if task_id % 3 == 0 else made

    def fails(task_id: Any) -> Any:
        if task_id == 4:
            raise ValueError("no box")
        return {"id": task_id}

    functions: Dict[str, Callable[..., Any]] = {
        "reads": reads,
        "silent": silent,
        "bound": bound,
        "fails": fails,
    }
    return functions[name]


@pytest.mark.parametrize("policy", ["stop", "continue"])
@pytest.mark.parametrize("name", ["reads", "silent", "bound", "fails"])
def test_a_function_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    name: str,
    policy: str,
) -> None:
    def run() -> Outcome:
        app = SimulationContext("Shop", factor=0, random_seed=3)
        app.with_stats("all")
        app.add_resource("packer", current_cap=1, max_cap=5)
        app.add_store("shelf")
        app.add_arrival("orders", "exponential", rate=0.8, spawn="pack")
        app.add_arrival("supplies", "exponential", rate=0.8, spawn="supply")
        app.task(
            name="pack",
            resource_id="packer",
            service_time=lambda entity: 0.5,
            wait={"timeout": 0.25},
            get={"store": "shelf"},
            finish_vars={"n": generator({"gen": "integer", "bounds": [1, 9]})},
            next="ship",
        )(function_of(name))

        @app.task(name="ship")
        def ship(task_id: Any, upstream: Any) -> Dict[str, Any]:
            return {"from": upstream.task_id}

        app.task(name="supply", put={"store": "shelf"})(lambda task_id: {"id": task_id})
        result = run_builder(app, 60, raises=True, on_unhandled_failure=policy)
        assert isinstance(result, Outcome)
        return result

    both(run)


def test_an_item_stays_with_its_flow(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
) -> None:
    text = model(KEYS["get from a store"]).replace(
        "payload: {event: shipped}",
        "payload: {event: shipped, id: {gen: expr, expr: item.id}}",
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    shipped = [r for r in outcome.records if "shipped" in str(r.get("value"))]
    assert shipped and all("id" in r["value"] for r in shipped)


@pytest.mark.parametrize("after", ["", "resource: bench, "])
def test_a_kept_unit_goes_back_when_the_next_task_starts(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    after: str,
) -> None:
    text = model("{service: packing, resource: packer, keep: [packer]}", "interrupts")
    text = text.replace(
        "  check:\n", f"  check:\n    service_time: 1\n    {after[:-2]}\n"
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None


def test_the_steps_are_used(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    """The other tests compare two ways, so they need to know that there are two."""
    used: List[str] = []
    needed = plain.MoreSteps.__init__

    def counted(self: Any, task: Any, flows: Any) -> None:
        used.append(task.name)
        needed(self, task, flows)

    monkeypatch.setattr(plain.MoreSteps, "__init__", counted)
    for name, keys in KEYS.items():
        if name in IN_THE_FLOW:
            continue
        used.clear()
        ranked = ", queue: priority" if name == "rank" else ""
        assert run_yaml_text(tmp_path, model(keys, packer=ranked), {}).error is None
        assert "pack" in used, name


@pytest.mark.parametrize("keys", ["wait for a signal", "wait for any", "wait for all"])
def test_a_signal_that_fails_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
) -> None:
    name = "van"
    # What `on_fail` hands on reads what the branches gave
    payload = f"payload: {{waits: {{gen: expr, expr: wait.{name}.done}}}}"
    text = model(KEYS[keys][:-1] + ", on_fail: leave}", payload=payload)
    text = text.replace(
        "leaves: {signal: van, payload: {event: van}}",
        "leaves: {payload: {event: van}, 'on': [{fire: {signal: van, fail: true, value: late, defused: true}}]}",
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert "'failed'" in str(outcome.records)


@pytest.mark.parametrize("steps", ["nothing", "interrupts"])
@pytest.mark.parametrize(
    "way",
    [
        "spawn: {task: part, count: 2}",
        "spawn: {task: part, copy_attributes: true}",
        "spawn: {task: part, after: 0.5}",
        "spawn: {task: part, args: {box: 3}}",
        "'on': [{spawn: {task: part}}]",
    ],
)
def test_a_spawned_entity_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    way: str,
    steps: str,
) -> None:
    text = model("{service: packing, resource: packer, " + way + "}", steps)
    text = text.replace(
        "  leave: ",
        """  part:
    service: packing
    resource: bench
    payload:
      parent: {gen: expr, expr: attr.parent}
      size: {gen: expr, expr: upstream.weight}
      weight: {gen: expr, expr: payload.weight}
      of: {gen: expr, expr: upstream.event}
    next: part_two
  part_two:
    wait: {timeout: 1}
    payload: {parent: "{{ attr.parent }}", before: {gen: expr, expr: payload.weight}, of: {gen: expr, expr: upstream.parent}}
  leave: """,
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    assert "'before'" in str(outcome.records)


def test_a_spawned_entity_starts_a_plain_flow(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    started = []
    start = plain.PlainFlow.starting

    def counted(flows: Any, task: Any, entity: Any) -> Any:
        started.append(task.name)
        return start(flows, task, entity)

    monkeypatch.setattr(plain.PlainFlow, "starting", counted)
    run_yaml_text(tmp_path, model("{service: packing, spawn: {task: fill}}"), {})
    assert "fill" in started


@pytest.mark.parametrize("policy", ["resume", "restart", "abandon"])
@pytest.mark.parametrize("keys", ["child", "child or a time", "children"])
def test_an_interrupt_of_a_child_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    policy: str,
) -> None:
    text = model(KEYS[keys], "interrupts of a child").replace(
        "    resource: bench\n    service_time: 0.4\n",
        f"    resource: bench\n    service_time: 0.4\n    on_interrupt: {policy}\n",
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert "'interrupted'" in str(outcome.records)
    assert (outcome.error is not None) is (policy == "abandon")


@pytest.mark.parametrize("way", ["stop", "continue", "on_fail"])
@pytest.mark.parametrize("keys", ["child", "child or a time", "children"])
def test_a_child_that_fails_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    way: str,
) -> None:
    given = KEYS[keys][:-1] + (", on_fail: leave}" if way == "on_fail" else "}")
    text = model(given).replace(
        "    service_time: 0.4\n", "    service_time: 3 - attr.size\n"
    )
    if way == "continue":
        text = text.replace(
            "until: 120}", "until: 120, on_unhandled_failure: continue}"
        )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert "'failed'" in str(outcome.records)


@pytest.mark.parametrize("keys", ["child", "batch", "wait for any unit"])
def test_a_key_of_this_release_needs_no_task_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, keys: str
) -> None:
    def refused(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("a TaskRun was made")

    monkeypatch.setattr(plain, "TaskRun", refused)
    outcome = run_yaml_text(tmp_path, model(KEYS[keys]), {})
    assert outcome.error is None and len(outcome.records) > 200


# A flow that begins with a task that takes no time, which needs no process before the first
# task that takes some
AT_ONCE = {
    "constant": "payload: {event: packed}",
    "draw": PAYLOAD,
    "expression": "payload: {twice: {gen: expr, expr: attr.size * 2}}",
    "vars": "vars: {a: {gen: uniform, low: 0, high: 1}}\n    payload: {a: {gen: var, name: a}}",
    "set": "set: {size: 3}\n    " + PAYLOAD,
    "set a draw": "set: {size: {gen: uniform, low: 1, high: 4}}\n    " + PAYLOAD,
    "signal": "signal: done\n    " + PAYLOAD,
    "spawn": "spawn: {task: part, count: 2}\n    " + PAYLOAD,
    "activate and spawn": "spawn: {task: part}\n    activate: [extras]\n    " + PAYLOAD,
    "spawn that fails": "spawn: {task: fault}\n    " + PAYLOAD,
    "previous": "payload: {last: {gen: previous, path: event, default: none}, event: packed}",
    "failure": "payload: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}",
    "failure that is handled": "payload: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}\n    on_fail: leave",
    "failure after it": "set: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}\n    "
    + PAYLOAD,
}
AFTER = {
    "a task that takes no time": "check",
    "a task that takes time": "ship",
    "none": "null",
    "a rule": "{when: [{condition: attr.size > 2, task: ship}], default: check}",
    "weights": "{weights: {ship: 1, check: 2}}",
    "itself": "{when: [{condition: payload.weight > 3, task: pack}], default: ship}",
    "a task that spawns too": "again",
}
# `part` spawns in its first step. SimPy begins the copy that `again` spawns, so it comes before
# those of `once_more`
PARTS = """  part:
    payload: {event: part}
    spawn: {task: fill}
    next: ship
  again:
    payload: {event: again}
    spawn: {task: leave, copy_attributes: true}
    next: once_more
  once_more:
    payload: {event: more}
    spawn: {task: part, count: 2}
    next: check
  fault: {payload: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}}
"""


@pytest.mark.parametrize("policy", ["stop", "continue"])
@pytest.mark.parametrize("after", list(AFTER))
@pytest.mark.parametrize("keys", list(AT_ONCE))
def test_a_flow_that_begins_at_once_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    after: str,
    policy: str,
) -> None:
    text = model("{}", payload=AT_ONCE[keys])
    text = text.replace("    next: check\n", f"    next: {AFTER[after]}\n")
    text = text.replace("  leave: ", PARTS + "  leave: ")
    text = text.replace("until: 120}", f"until: 120, on_unhandled_failure: {policy}}}")
    # In these no flow is plain: the run ends at its first failure, or each task reads the
    # payload before
    used = (keys, after) not in (("failure", "none"), ("previous", "itself"))
    outcome = both(
        lambda: run_yaml_text(tmp_path, text, {}), used or policy == "continue"
    )
    if "fail" not in keys and after != "itself":  # which reads payload.weight
        assert outcome.error is None and len(outcome.records) > 200


def test_a_flow_that_begins_at_once_has_no_process(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    launched: List[str] = []
    begin = plain.PlainFlows._begin

    def counted(self: Any, flow: Any, *args: Any) -> None:
        launched.append(flow.task.name)
        begin(self, flow, *args)

    monkeypatch.setattr(plain.PlainFlows, "_begin", counted)
    text = model("{}", payload="payload: {event: packed}")
    outcome = run_yaml_text(tmp_path, text, {})
    packed = [r for r in outcome.records if r.get("task") == "pack"]
    assert len(packed) > 100
    assert "ship" in launched and not {"pack", "check"} & set(launched)


@pytest.mark.parametrize(
    "name", ["plain", "constant", "reads", "calls", "template", "unfit"]
)
def test_a_function_that_begins_at_once_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    name: str,
) -> None:
    seen: List[Any] = []

    def run() -> Outcome:
        app = SimulationContext("Shop", factor=0, random_seed=3)
        app.with_stats("all")
        app.add_arrival("orders", "exponential", rate=0.8, spawn="pack")
        made = Template({"id": {"gen": "sequence"}}, name="tasks.pack")

        def calls(task_id: Any) -> Dict[str, Any]:
            process = app.env.active_process
            assert process is not None
            seen.append(process.name)
            return {"id": task_id}

        # A value that no record can hold, which ends the run
        unfit = {"id": object()}
        functions: Dict[str, Callable[..., Any]] = {
            "unfit": lambda task_id: unfit,
            "constant": lambda task_id: {"event": "packed", "size": 1.5, "from": None},
            "plain": lambda task_id: {"id": task_id},
            "reads": lambda task_id, entity: {"key": entity.key},
            "calls": calls,
            "template": lambda task_id: made,
        }
        app.task(name="pack", next="ship")(functions[name])
        app.task(name="ship", service_time=1)(lambda task_id: {"id": task_id})
        result = run_builder(app, 60, raises=True)
        assert isinstance(result, Outcome)
        return result

    outcome = both(run)
    assert (outcome.error is not None) is (name == "unfit")
    # A function that can look at its process is called in one of its own
    assert set(seen) == ({"pack"} if name == "calls" else set())


@pytest.mark.parametrize("policy", ["resume", "restart", "abandon"])
def test_a_batch_of_two_tasks_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    policy: str,
) -> None:
    """One of the two has a patience, so its instances run in a `TaskRun`, and either can
    be the member that serves the other."""
    batch = "batch: {name: van, size: 3, timeout: 2}, service: packing, resource: team"
    keys = f"{{{batch}, on_interrupt: {policy}, on_interrupt_next: leave}}"
    if policy != "abandon":
        keys = f"{{{batch}, on_interrupt: {policy}}}"
    payload = "payload: {event: packed, by: {gen: expr, expr: unit.name}}"
    text = model(keys, "interrupts", payload=payload).replace(
        "  supply: {put: {store: shelf}, payload: {event: made, id: {gen: sequence}}}\n",
        f"  supply: {{{batch}, patience: 1.5, payload: {{event: made, by: {{gen: expr, expr: unit.name}}}}}}\n",
    )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    found = str(outcome.records)
    assert "'reneged'" in found and "'interrupted'" in found and "'made'" in found


def test_the_constant_of_a_function() -> None:
    held = {"event": "sent"}

    def keyword(task_id: Any, *, entity: Any) -> Dict[str, Any]:
        return {"event": "sent", "n": 1}

    assert constant_of(lambda task_id: {"event": "sent"}) == {"event": "sent"}
    assert constant_of(keyword) == {"event": "sent", "n": 1}
    # One reads an argument or a name, holds a list, calls, or gives no mapping
    assert constant_of(lambda task_id: {"id": task_id}) is None
    assert constant_of(lambda task_id: held) is None
    assert constant_of(lambda task_id: {"sizes": [1, 2]}) is None
    assert constant_of(lambda task_id: {"sizes": (1, 2)}) is None
    assert constant_of(lambda task_id: {"id": str()}) is None
    assert constant_of(lambda task_id: None) is None
    assert constant_of(dict) is None
    # A key that no mapping can have
    assert constant_of(lambda task_id: {{}: 1}) is None


def test_a_function_that_asks_a_held_object_can_read_more() -> None:
    holder: Dict[str, Any] = {"env": object()}
    name = "van"
    assert reads_arguments_alone(lambda task_id: {"id": task_id, "by": name})
    assert reads_arguments_alone(lambda task_id: holder)
    assert not reads_arguments_alone(lambda task_id: holder["env"].now)
    assert not reads_arguments_alone(lambda task_id: f"{holder['env']}")


@pytest.mark.parametrize("way", ["", "on_renege: leave, "])
def test_a_patience_that_runs_out_needs_no_task_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, way: str
) -> None:
    made: List[Any] = []
    init = plain.TaskRun.__init__

    def counted(self: Any, *args: Any, **kwargs: Any) -> None:
        made.append(self)
        init(self, *args, **kwargs)

    monkeypatch.setattr(plain.TaskRun, "__init__", counted)
    text = model(f"{{{way}service: packing, resource: packer, patience: 0.7}}")
    assert "'reneged'" in str(run_yaml_text(tmp_path, text, {}).records)
    assert bool(made) is bool(way)


@pytest.mark.parametrize("is_timed", [False, True])
def test_a_function_that_gives_one_template_and_then_another(
    both: Callable[..., Outcome],  # noqa: F811
    is_timed: bool,
) -> None:
    """Each payload is made from what the function gave for that instance."""
    small = Template({"size": {"gen": "uniform", "low": 0, "high": 1}}, name="small")
    large = Template({"size": {"gen": "uniform", "low": 5, "high": 9}}, name="large")

    def run() -> Any:
        app = SimulationContext("M", factor=0, random_seed=3)
        app.add_arrival("a", dist="constant", value=1, spawn="pack", first_at=0)
        given = [small, small, large, {"size": "none"}, small, {"size": 2}, large]
        app.task(name="pack", service_time=0.5 if is_timed else None)(
            lambda task_id: given[task_id % 7]
        )
        return run_builder(app, 30, raises=True)

    sizes = [
        record["value"]["size"]
        for record in both(run).records
        if "size" in record["value"]
    ]
    assert len(sizes) >= 28 and {"none", 2} <= set(sizes)
    assert all(size <= 1 or size == 2 or size >= 5 for size in sizes if size != "none")


RESUMED = {
    "a drawn time": "{service: packing, resource: packer",
    "a constant time": "{service_time: 1, resource: packer",
    "no resource": "{service_time: 1",
    "a unit that is kept": "{service_time: 1, resource: packer, keep: [packer]",
}
INTERRUPTED = {
    "interrupts": "",
    "breakdowns": BREAKS,
    "preemptions": ", queue: priority, preempt: true",
    "a line with a limit": ", queue_limit: 1" + BREAKS,
}


def interrupted(keys: str, way: str, policy: str, cause: str, is_even: bool) -> str:
    """A model with no statistics, where the flow goes on with an instance that is
    interrupted in its service."""
    more = f", on_interrupt: {policy}"
    if policy == "abandon":
        more += ", on_interrupt_next: leave"
    if way == "preemptions" and "resource" in RESUMED[keys]:
        more += ", priority: attr.rank"
    if way == "a line with a limit" and "resource" in RESUMED[keys]:
        more += ", on_balk: leave"
    text = model(RESUMED[keys] + more + "}", "capacity", INTERRUPTED[way])
    steps = "".join(
        f"  - {{at: {at}, interrupt: {{task: pack, cause: {cause}}}}}\n"
        for at in (3, 4, 9, 9.5, 14, 22, 22, 31, 32, 33, 47.25, 60, 75, 93, 101)
    )
    text = text.replace("scenario:\n", "scenario:\n" + steps)
    if is_even:
        # Orders that arrive, end and are interrupted at the same instants
        text = text.replace("exponential\n    rate: 1.2", "constant\n    value: 0.5")
    return text.replace("stats: all\n", "")


@pytest.mark.parametrize("is_even", [False, True], ids=["drawn", "even"])
@pytest.mark.parametrize("cause", ["recall", "null", "{a: 1}"])
@pytest.mark.parametrize("policy", ["resume", "restart", "abandon"])
@pytest.mark.parametrize("way", list(INTERRUPTED))
@pytest.mark.parametrize("keys", list(RESUMED))
def test_a_service_that_is_interrupted_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    way: str,
    policy: str,
    cause: str,
    is_even: bool,
) -> None:
    text = interrupted(keys, way, policy, cause, is_even)
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    records = str(outcome.records)
    assert "'interrupted'" in records
    assert ("'resumed'" in records) is (policy != "abandon")
    if way == "preemptions" and "resource" in RESUMED[keys]:
        # Without the ones that wait, the orders that arrive evenly find a free unit
        assert "'preempted'" in records or (is_even and policy == "abandon")


@pytest.mark.parametrize("way", ["interrupts", "breakdowns", "preemptions"])
def test_a_service_that_is_interrupted_needs_no_task_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, way: str
) -> None:
    handed: List[Any] = []
    hand_over = plain.PlainFlow._hand_over

    def counted(self: Any, state: Any, *args: Any) -> Any:
        if state.begun is not None:  # it is in service, and does not wait for a unit
            handed.append(self.task.name)
        return hand_over(self, state, *args)

    monkeypatch.setattr(plain.PlainFlow, "_hand_over", counted)
    text = interrupted("a drawn time", way, "resume", "recall", False)
    # A rank of the entity is asked for in `steps.py`, and that of the task is not
    text = text.replace("priority: attr.rank", "priority: 2")
    if way == "preemptions":  # a task that comes first takes the packer from the others
        text = text.replace(
            "leaves: {signal: van",
            "leaves: {signal: van, service: packing, resource: packer, priority: 1",
        )
    outcome = run_yaml_text(tmp_path, text, {})
    records = str(outcome.records)
    assert outcome.error is None and "'resumed'" in records
    assert ("'preempted'" in records) is (way == "preemptions")
    assert not handed


# A flow of one task that waits at most for a time, a signal, another flow, a `get` and a
# `put`, which runs in `brief`
ONE_TASK = {
    "nothing": "{resource: null}",
    **{
        name: KEYS[name] for name in ("get alone", "wait for all", "wait by expression")
    },
    "time": "{wait: {timeout: 0.8}}",
    "drawn time": "{wait: {timeout: {gen: uniform, low: 0, high: 2}}}",
    "signal": "{wait: {signal: van}}",
    "signal or time": "{wait: {any: {van: {signal: van}, limit: {timeout: 2}}}}",
    "signal and time": "{wait: {all: {van: {signal: van}, limit: {timeout: 2}}}}",
    "child": KEYS["child alone"],
    "child or a time": "{wait: {any: {look: {task: look}, limit: {timeout: 0.5}}}}",
    "put": "{put: {store: shelf}}",
    "put an item": "{put: {store: shelf, item: {gen: attr, name: rank}}}",
    "wait, get and put": "{wait: {timeout: 0.3}, get: {store: shelf}, put: {container: tank, amount: 1}}",
    "get an amount": "{get: {container: tank, amount: 2}}",
}
CONSTANT = "payload: {event: packed, n: 1}"


def one_task(keys: str, steps: str = "nothing", payload: str = PAYLOAD) -> str:
    text = model(keys, steps, payload=payload)
    assert text.count("    next: check\n") == 1
    return text.replace("    next: check\n", "")


def runs_of_brief(monkeypatch: pytest.MonkeyPatch) -> List[str]:
    """The tasks that `brief` runs from now on."""
    names: List[str] = []
    made = plain._runners

    def counted(flows: Any) -> Any:
        go, brief = made(flows)

        def run(flow: Any, task: Any, *args: Any) -> Any:
            names.append(task.name)
            return brief(flow, task, *args)

        return go, run

    monkeypatch.setattr(plain, "_runners", counted)
    return names


@pytest.mark.parametrize("stats", ["all", "none"])
@pytest.mark.parametrize("payload", [PAYLOAD, CONSTANT], ids=["drawn", "constant"])
@pytest.mark.parametrize("steps", ["nothing", "interrupts"])
@pytest.mark.parametrize("keys", list(ONE_TASK))
def test_a_flow_of_one_task_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    keys: str,
    steps: str,
    payload: str,
    stats: str,
) -> None:
    names = runs_of_brief(monkeypatch)
    text = one_task(ONE_TASK[keys], steps, payload)
    text = text.replace("stats: all\n", f"stats: {stats}\n")
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    assert outcome.error is None
    assert "pack" in names or keys == "nothing"  # which begins with no process at all


@pytest.mark.parametrize("way", ["stop", "continue", "on_fail"])
@pytest.mark.parametrize(
    "keys, payload",
    [
        ("{wait: {timeout: 3 - attr.size}}", PAYLOAD),
        ("{get: {container: tank, amount: attr.size - 2}}", PAYLOAD),
        ("{put: {container: tank, amount: attr.size - 2}}", PAYLOAD),
        ("{wait: {timeout: 0.2}}", "payload: {b: {gen: expr, expr: 1 / (attr.rank - 2)}}"),
        ("{wait: {task: look}}", PAYLOAD),
    ],
    ids=["wait", "get", "put", "payload", "child"],
)  # fmt: skip
def test_a_flow_of_one_task_that_fails_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    tmp_path: Any,
    keys: str,
    payload: str,
    way: str,
) -> None:
    given = keys[:-1] + (", on_fail: leave}" if way == "on_fail" else "}")
    text = one_task(given, payload=payload)
    if "look" in keys:
        text = text.replace("service_time: 0.4\n", "service_time: 3 - attr.size\n")
    if way == "continue":
        text = text.replace(
            "until: 120}", "until: 120, on_unhandled_failure: continue}"
        )
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    if way == "stop":
        assert outcome.error is not None
    else:
        assert "'failed'" in str(outcome.records)


@pytest.mark.parametrize("policy", ["stop", "continue"])
@pytest.mark.parametrize("kind", ["kept", "mixed", "fails", "text", "one template"])
def test_a_function_of_a_flow_of_one_task_gives_the_same_records(
    both: Callable[..., Outcome],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    policy: str,
) -> None:
    drawn = Template({"n": {"gen": "uniform", "low": 0, "high": 1}}, name="drawn")
    kept: Dict[str, Any] = {"n": 0}

    def make(task_id: Any) -> Any:
        if kind == "kept":  # and changed at each call, so a record needs a copy
            kept["n"] = task_id
            return kept
        if kind == "fails" and task_id == 9:
            raise ValueError("no box")
        if kind == "text" and task_id == 9:
            return "no mapping"
        if kind == "one template" and task_id > 4:
            return drawn
        if kind == "mixed":
            return [{"n": task_id}, NO_RECORD, drawn, {"n": -1}][task_id % 4]
        return {"n": task_id}

    names = runs_of_brief(monkeypatch)

    def run() -> Any:
        app = SimulationContext("M", factor=0, random_seed=3)
        app.add_arrival("a", dist="constant", value=1, spawn="pack", first_at=0)
        app.task(name="pack", wait={"timeout": 0.5})(make)
        return run_builder(app, 30, raises=True, on_unhandled_failure=policy)

    records = [r["value"] for r in both(run).records if "n" in str(r.get("value"))]
    assert "pack" in names
    if kind == "kept":
        numbers = [value["n"] for value in records if "n" in value]
        assert numbers == sorted(set(numbers)) and len(numbers) >= 28


@pytest.mark.parametrize("steps", ["nothing", "interrupts", "capacity"])
@pytest.mark.parametrize("limit", ["", ", queue_limit: 1"], ids=["any line", "limit"])
@pytest.mark.parametrize("keys", ["wait for any unit", "wait for all units"])
def test_a_wait_for_units_needs_no_second_generator(
    both: Callable[..., Outcome],  # noqa: F811
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    keys: str,
    limit: str,
    steps: str,
) -> None:
    asked: List[Any] = []
    asker = plain.asker

    def counted(flows: Any) -> Any:
        ask = asker(flows)

        def run(flow: Any, *args: Any) -> Any:
            asked.append(flow.task.name)
            return ask(flow, *args)

        return run

    monkeypatch.setattr(plain, "asker", counted)
    text = model(KEYS[keys], steps, packer=limit)
    outcome = both(lambda: run_yaml_text(tmp_path, text, {}))
    # A full line fails the run, as nothing says where a balking order goes
    assert outcome.error is None or (limit and "is full" in str(outcome.error))
    assert "pack" not in asked


def test_a_wait_that_is_interrupted_begins_again_in_full(tmp_path: Any) -> None:
    """What is left counts for a wait on a time alone, and not for one of several."""
    text = one_task(ONE_TASK["signal or time"], "interrupts")
    records = run_yaml_text(tmp_path, text, {}).records
    ended = {
        record["instance"]: record["sim_ts"]
        for record in records
        if record.get("task") == "pack" and "packed" in str(record["value"])
    }
    last = {
        record["instance"]: record["sim_ts"]
        for record in records
        if record.get("task") == "pack" and "interrupted" in str(record["value"])
    }
    assert last
    vans = [record["sim_ts"] for record in records if record.get("task") == "leaves"]
    for number, at in last.items():
        van = min((time for time in vans if time >= at), default=float("inf"))
        assert ended[number] == pytest.approx(min(at + 2, van))
