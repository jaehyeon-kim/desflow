"""What a run keeps about its instances, flows, stores and records, each compared with
the plain way to find the same."""

import random
import statistics
from collections import Counter
from types import SimpleNamespace

import pytest

from desflow import SimulationContext
from desflow.builder.runs import RunState
from desflow.builder.task import _Suspension
from desflow.values import Template, generator, runtime
from tests.conformance.harness import probe, run_builder


def load(folder, text):
    (folder / "model.yaml").write_text(text, encoding="utf-8")
    return SimulationContext.from_yaml(folder / "model.yaml")


def payloads(records, task):
    """The payloads that a task wrote, without its status records."""
    return [
        record["value"]
        for record in records
        if record["stream_type"] == "event"
        and record["task"] == task
        and "status" not in record["value"]
    ]


# The instance that each process runs

STEPS = """
simulation: {sim_id: S, factor: 0, random_seed: 5}
resources: {desk: {current_cap: 2, queue: priority, preempt: true}}
arrivals:
  jobs: {dist: exponential, mean: 2, spawn: check}
  rush: {dist: exponential, mean: 7, spawn: urgent}
tasks:
  check: {service_time: 3, payload: {e: checked}, spawn: {task: note}, next: work}
  work: {resource: desk, priority: 1, service_time: 4, payload: {e: worked}, next: file}
  urgent: {resource: desk, priority: 0, service_time: 2, payload: {e: rushed}}
  note: {service_time: 5, payload: {e: noted}}
  file: {service_time: 1, payload: {e: filed}}
"""


def test_the_entity_of_a_process_is_that_of_the_instance_it_runs(tmp_path):
    app = load(tmp_path, STEPS)

    def read(context):
        state = context._run
        running = [run for runs in state.running.values() for run in runs]
        plain = {run.flow.process: str(run.entity.key) for run in running}
        assert len(plain) == len(running)
        found = {process: state.entity_key_of(process) for process in plain}
        # A process that has ended, or runs no task, is not kept
        assert set(state.running_in) == set(plain)
        assert state.entity_key_of(context.env.active_process) is None
        return found == plain and len(plain)

    look, readings = probe([10.5, 50.5, 100.5, 199.5], read)
    app.add_process(look)
    records = run_builder(app, 200)
    assert all(count > 1 for _, count in readings)
    # The records of a preemption name the entity that took the desk
    taken = [
        record["value"]["preempted_by"]
        for record in records
        if record["stream_type"] == "event" and record["value"].get("preempted_by")
    ]
    assert taken and all(key.startswith("rush-") for key in taken)


# Flows that an instance with `whole_flow` can wait for


class Process:
    """A process of a flow, whose end a test chooses."""

    def __init__(self):
        self.callbacks = []

    def end(self):
        for callback in self.callbacks:
            callback(self)


class Instance:
    """An instance of a task."""

    def __init__(self):
        self.flow = SimpleNamespace(process=Process())


@pytest.mark.parametrize("seed", range(10))
def test_an_ended_flow_counts_while_an_instance_runs_that_saw_its_end(seed):
    draw, state = random.Random(seed), RunState()
    started, alive, waiting = [], [], []
    seen_by = {}  # an ended flow, and the waiting instances that ran at its end
    for _ in range(2000):
        step = draw.choice(["start", "start", "end", "wait", "stop"])
        if step == "start":
            run = Instance()
            state.note_flow("work", run)
            state.follow_flow(run.flow.process)
            started.append(run)
            alive.append(run)
        elif step == "end" and alive:
            run = alive.pop(draw.randrange(len(alive)))
            run.flow.process.end()
            seen_by[run] = set(waiting)
        elif step == "wait":
            waiting.append(Instance())
            state.flow_waiter_started(["work"], waiting[-1])
        elif step == "stop" and waiting:
            run = waiting.pop(draw.randrange(len(waiting)))
            state.flow_waiter_stopped(["work"], run)
        plain = [
            run
            for run in started
            if run not in seen_by or not seen_by[run].isdisjoint(waiting)
        ]
        assert state.flows_of("work") == plain


def test_a_wait_for_whole_flows_takes_each_flow_once(tmp_path):
    """Each flow runs `work` three times, so three instances lead to one process."""
    app = load(
        tmp_path,
        """
simulation: {sim_id: S, factor: 0, random_seed: 1}
arrivals:
  jobs: {initial: 2, attributes: {round: 0}, spawn: work}
  looks: {initial: 1, spawn: hold}
tasks:
  work:
    service_time: 2
    set: {round: {gen: expr, expr: "attr.round + 1"}}
    payload: {e: worked}
    next: {when: [{condition: "attr.round < 3", task: work}]}
  hold: {service_time: 3, payload: {e: held}, next: look}
  look: {wait: {running: {task: work, whole_flow: true}}, payload: {e: looked}}
""",
    )
    asked = []

    @app.add_process
    def watch(context):
        real = context.env.all_of
        context.env.all_of = lambda events: asked.append(list(events)) or real(events)
        yield context.env.timeout(0)

    records = run_builder(app, 20)
    ended = [r["sim_ts"] for r in records if r["value"] == {"e": "looked"}]
    assert ended == [6.0]
    assert [len(events) for events in asked] == [2]


# Suspended instances


def test_a_suspended_instance_leaves_without_a_search_of_the_others(env):
    compared = Counter()

    class Counted(_Suspension):
        def __eq__(self, other):
            compared["times"] += 1
            return self is other

        __hash__ = _Suspension.__hash__

    state = RunState()
    run = SimpleNamespace(
        env=env,
        spec=SimpleNamespace(name="park"),
        parts=SimpleNamespace(run=state),
    )
    events = [Counted(run) for _ in range(300)]
    for event in reversed(events[100:]):
        event.cancel()
        event.cancel()  # one that is not listed any more changes nothing
    left = list(state.suspended["park"])
    assert compared["times"] == 0
    assert all(one is other for one, other in zip(left, events[:100], strict=True))


# The stores and containers by name


def test_the_levels_are_those_of_every_store_and_container_made_so_far(tmp_path):
    app = load(
        tmp_path,
        """
simulation: {sim_id: S, factor: 0, random_seed: 1}
stores: {shelf: {family: true}, box: {}}
containers: {tank: {family: true, max_cap: 100, level: 5}}
arrivals:
  jobs:
    {dist: constant, value: 1, attributes: {n: {gen: sequence}}, spawn: fill}
tasks:
  fill:
    put: {container: {of: tank, key: "attr.n % 7"}, amount: 1}
    payload: {n: {gen: attr, name: n}}
    next: keep
  keep: {put: {store: {of: shelf, key: "attr.n % 5"}}, payload: {e: kept}}
""",
    )

    def read(context):
        holders = context._run.holders
        plain = {**holders.stores, **holders.containers}
        found = holders.levels()
        assert found == plain and list(found) == list(plain)
        # Every expression reads one mapping, which is not made again without a change
        assert holders.levels() is found
        return len(found)

    look, readings = probe([0.5, 1.5, 3.5, 6.5, 20.5], read)
    app.add_process(look)
    run_builder(app, 21)
    assert [count for _, count in readings] == [1, 3, 7, 12, 13]


# Records of other tasks

SUMS = """
simulation: {sim_id: S, factor: 0, random_seed: 9}
arrivals:
  sales: {dist: constant, value: 1, spawn: sell}
  looks: {dist: constant, value: 10, first_at: 10.5, spawn: look}
tasks:
  sell: {payload: {amount: AMOUNT}, history: 40}
  look:
    payload:
      sum: {gen: aggregate, task: sell, path: amount, last: 500, function: sum}
      mean: {gen: aggregate, task: sell, path: amount, last: 40, function: mean}
      min: {gen: aggregate, task: sell, path: amount, last: 500, function: min}
      max: {gen: aggregate, task: sell, path: amount, last: 500, function: max}
      last: {gen: aggregate, task: sell, path: amount, last: 7, function: mean}
"""


@pytest.mark.parametrize(
    "amount",
    ["{gen: uniform, low: 0, high: 9}", "{gen: integer, bounds: [-5, 5]}"],
)
def test_an_aggregate_is_the_plain_figure_of_the_rows_kept(
    amount, tmp_path, monkeypatch
):
    monkeypatch.setattr(
        runtime._Rows, "newest", lambda self: pytest.fail("each row was read alone")
    )
    app = load(tmp_path, SUMS.replace("AMOUNT", amount))
    records = run_builder(app, 101)
    looks, sold = 0, []
    for record in records:
        if record["stream_type"] != "event":
            continue
        value = record["value"]
        if record["task"] == "sell":
            sold.append(value["amount"])
            continue
        looks += 1
        kept = sold[-40:]  # the history of the task
        assert value["sum"] == pytest.approx(sum(kept))
        assert value["mean"] == pytest.approx(statistics.fmean(kept))
        assert (value["min"], value["max"]) == (min(kept), max(kept))
        assert value["last"] == pytest.approx(statistics.fmean(kept[-7:]))
    assert looks == 10


# Templates made in a function


def test_a_template_is_not_taken_for_an_earlier_one_at_its_address():
    """Python gives a new object the `id` of one that is gone."""
    app = SimulationContext("S", factor=0)
    app.start(until=1)
    try:
        for number in range(400):
            unique = bool(number % 2)
            made = Template(
                {"n": {"gen": "integer", "bounds": [0, 9], "unique": unique}}
            )
            assert app.values.has_unique(made) is unique
            del made
    finally:
        app.close()


def test_a_run_that_starts_again_with_no_template_kept_goes_on(monkeypatch):
    monkeypatch.setattr(runtime, "_MOST_PREPARED", 10)
    app = SimulationContext("S", factor=0, random_seed=2)
    app.add_arrival("jobs", "constant", value=1, spawn="work")

    @app.task()
    def work(task_id):
        return Template({"n": task_id, "size": {"gen": "integer", "bounds": [1, 6]}})

    found = payloads(run_builder(app, 100.5), "work")
    assert [value["n"] for value in found] == list(range(100))
    assert {value["size"] for value in found} == set(range(1, 7))
    assert len(app.values._prepared) <= 10


def test_a_payload_that_is_no_template_says_whether_a_generator_is_unique():
    app = SimulationContext("S", factor=0)
    app.start(until=1)
    try:
        for unique in (True, False):
            payload = {"ids": [generator({"gen": "uuid", "unique": unique})]}
            assert app.values.has_unique(payload) is unique
        assert not app.values.has_unique({"n": 1})
    finally:
        app.close()


def test_an_aggregate_with_a_path_reads_the_nested_value():
    """A payload may also have a key with the text of the path."""
    app = SimulationContext("S", factor=0)
    app.add_arrival("jobs", "constant", value=1, spawn="sell")
    total = {"gen": "aggregate", "task": "sell", "function": "sum", "last": 5}
    look_at = Template({"sum": {**total, "path": "a.b"}})

    @app.task(next="look", history=5)
    def sell(task_id):
        return {"a.b": 100, "a": {"b": 2}}

    @app.task()
    def look(task_id):
        return look_at

    found = payloads(run_builder(app, 3.5), "look")
    assert [value["sum"] for value in found] == [2, 4, 6]
