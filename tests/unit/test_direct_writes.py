"""A task that only writes its payload runs without a process, with the same records."""

import asyncio
import queue
from typing import Any, Dict, List

import pytest

from desflow import SimulationContext
from desflow.connectors.egress.base import BaseEgress
from desflow.builder.task import TaskFailed
from desflow.builder.tasks import Tasks, _only_returns
from desflow.values import Template


class Keep(BaseEgress):
    """A sink that keeps every record."""

    def __init__(self):
        self.records: List[Dict[str, Any]] = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records.extend(egress_queue.get_nowait())
            except queue.Empty:
                await asyncio.sleep(0.01)


ORDER = {
    "order_id": {"gen": "sequence", "start": 1},
    "customer": {"gen": "lookup", "task": "customer", "path": "id"},
    "total": {"gen": "uniform", "low": 5, "high": 200, "decimals": 2},
}
BLUEPRINT = """
simulation: {sim_id: Shop, factor: 0, random_seed: 7}
arrivals:
  orders: {dist: exponential, rate: 1, spawn: order}
  customers: {dist: exponential, rate: 0.2, spawn: customer}
tasks:
  customer: {payload: {id: {gen: sequence}}}
  order:
    payload:
      order_id: {gen: sequence, start: 1}
      customer: {gen: lookup, task: customer, path: id}
      total: {gen: uniform, low: 5, high: 200, decimals: 2}
"""


def builder(**kwargs: Any) -> SimulationContext:
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
    app.add_arrival("orders", "exponential", rate=1, spawn="order")
    app.add_arrival("customers", "exponential", rate=0.2, spawn="customer")
    customer = Template({"id": {"gen": "sequence"}}, name="tasks.customer")
    order = Template(ORDER, name="tasks.order")

    @app.task(name="customer", history=1000)
    def customer_task(task_id):
        return customer

    @app.task(name="order", **kwargs)
    def order_task(task_id):
        return order

    return app


def yaml(tmp_path: Any) -> SimulationContext:
    path = tmp_path / "shop.yaml"
    path.write_text(BLUEPRINT)
    return SimulationContext.from_yaml(path)


def records(app: SimulationContext, **run: Any) -> List[Dict[str, Any]]:
    sink = Keep()
    app.add_egress(sink)
    app.run(**{"until": 200, **run})
    return [
        {key: item for key, item in record.items() if key != "timestamp"}
        for record in sink.records
    ]


@pytest.fixture
def written(monkeypatch):
    """The tasks whose arrivals write without a process."""
    found = []
    writer = Tasks.writer

    def noted(self, context, parts, task):
        write = writer(self, context, parts, task)
        if write is not None:
            found.append(task)
        return write

    monkeypatch.setattr(Tasks, "writer", noted)
    return found


def by_process(monkeypatch):
    monkeypatch.setattr(Tasks, "writer", lambda *args: None)


@pytest.mark.parametrize("form", ["yaml", "builder"])
@pytest.mark.parametrize("stats", ["none", "basic", "all"])
def test_the_records_are_those_of_a_process(
    form, stats, tmp_path, written, monkeypatch
):
    """Orders before the first customer are dropped in both ways as well."""

    def make():
        app = yaml(tmp_path) if form == "yaml" else builder()
        return app.with_stats(stats)

    direct = records(make())
    assert sorted(written) == ["customer", "order"]
    by_process(monkeypatch)
    assert direct == records(make())
    assert len([r for r in direct if r.get("task") == "order"]) > 100


@pytest.mark.parametrize("run", [{"steps": True}, {"on_unhandled_failure": "continue"}])
def test_a_run_that_shows_its_steps_or_goes_on_uses_processes(run, written):
    assert records(builder(), **run) and written == []


@pytest.mark.parametrize("trace", [False, True])
def test_a_traced_run_lists_the_events_of_each_process(trace, monkeypatch):
    def run():
        app = builder().with_stats("basic", trace=trace)
        sink = Keep()
        app.add_egress(sink, **({"when": "trace"} if trace else {}))
        app.run(until=60)
        return len(sink.records)

    direct = run()
    by_process(monkeypatch)
    assert direct == run() > 10


def test_a_drain_ends_with_the_same_records(monkeypatch):
    direct = records(builder(), until=50, drain=True)
    by_process(monkeypatch)
    assert direct == records(builder(), until=50, drain=True)


def test_a_payload_that_cannot_be_drawn_fails_the_task(monkeypatch):
    """The run stops with the error of the task, after its `failed` record."""

    def run():
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=7)
        app.add_arrival("orders", "constant", value=1, spawn="order")
        bad = Template(
            {
                "n": {"gen": "sequence"},
                "at": {"gen": "integer", "bounds": [1, {"gen": "sequence"}]},
            },
            name="tasks.order",
        )

        @app.task(name="order")
        def order(task_id):
            return bad

        sink = Keep()
        app.add_egress(sink)
        with pytest.raises(Exception) as error:
            app.run(until=10)
        kept = [{**r, "timestamp": None} for r in sink.records]
        return type(error.value), str(error.value), kept

    direct = run()
    by_process(monkeypatch)
    assert direct == run()
    assert direct[2][-1]["value"]["status"] == "failed"


SHARED = """
simulation: {sim_id: Shop, factor: 0, random_seed: 7}
variables: {stock: 1000, seen: {}, low: 0}
arrivals:
  orders: {dist: exponential, rate: 1, spawn: order, attributes: {size: 2}}
  reviews: {dist: exponential, rate: 0.2, spawn: review}
tasks:
  review:
    payload:
      customer: {gen: integer, bounds: [1, 9]}
      status: {gen: one_of, choices: [bronze, gold]}
  order:
    vars:
      row: {gen: lookup, task: review, latest_by: customer}
      amount: {gen: integer, bounds: [1, 5]}
      twice: {gen: expr, expr: "amount * 2 + t * 0"}
    payload:
      order_id: {gen: sequence, start: 1}
      status: {gen: expr, expr: "row['status']"}
      amount: {gen: var, name: twice}
      stock: {gen: expr, expr: "registry['Shop.variables.stock']"}
      size: {gen: attr, name: size}
    on:%(actions)s
"""
STOCK = """
      - path: Shop.variables.stock
        value: {gen: expr, expr: "registry['Shop.variables.stock'] - amount"}"""
SEEN = """
      - path: Shop.variables.seen
        key: {gen: expr, expr: "row['status']"}
        value: {gen: var, name: twice}"""
LOW = """
      - path: Shop.variables.low
        when: "registry['Shop.variables.stock'] < 900 and attr.size == 2 and t > 50"
        value: 1"""


def shared(tmp_path: Any, actions: str) -> SimulationContext:
    path = tmp_path / "shared.yaml"
    path.write_text(SHARED % {"actions": actions}, encoding="utf-8")
    return SimulationContext.from_yaml(path)


@pytest.mark.parametrize("actions", [STOCK, STOCK + LOW, SEEN + STOCK, SEEN])
@pytest.mark.parametrize("stats", ["none", "all"])
def test_vars_and_changes_of_the_registry_need_no_process(
    actions, stats, tmp_path, written, monkeypatch
):
    def run():
        app = shared(tmp_path, actions).with_stats(stats)
        changes = []
        app.on_change.append(lambda c: changes.append((c.path, c.new, c.at, c.key)))
        return records(app, until=400), changes

    direct = run()
    assert sorted(written) == ["order", "review"]
    by_process(monkeypatch)
    assert direct == run()
    assert len(direct[1]) > 200


@pytest.mark.parametrize(
    "actions",
    [
        """
      - spawn: {task: review}""",
        STOCK.replace("- amount", "- users.desk"),
        """
      - path: Shop.variables.low
        value: {gen: expr, expr: process.instance}""",
    ],
    ids=["spawn", "reads_a_resource", "reads_the_process"],
)
def test_an_action_that_does_or_reads_more_keeps_the_process(
    actions, tmp_path, written
):
    path = tmp_path / "shared.yaml"
    text = SHARED % {"actions": actions}
    path.write_text(
        text + "resources: {desk: {current_cap: 1, max_cap: 1}}\n", encoding="utf-8"
    )
    app = SimulationContext.from_yaml(path)
    assert records(app, until=60) and "order" not in written


@pytest.mark.parametrize("stats", ["none", "all"])
@pytest.mark.parametrize("place", ["on", "when", "vars", "payload"])
def test_a_value_that_cannot_be_worked_out_stops_the_run_in_the_same_way(
    place, stats, tmp_path, monkeypatch
):
    """`on:` still runs after a payload that fails, with the vars that were drawn."""
    bad = "10 / (0 if t > 60 else 1)"
    actions = STOCK.replace("- amount", "* 1 + 0 * amount")
    text = SHARED % {"actions": actions}
    if place == "on":
        text = text.replace("registry['Shop.variables.stock'] * 1 + 0 * amount", bad)
    elif place == "when":
        text = text + f'        when: "{bad} > 0"\n'
    elif place == "vars":
        text = text.replace("amount * 2 + t * 0", bad)
    else:
        text = text.replace("row['status']", bad)

    def run():
        path = tmp_path / "shared.yaml"
        path.write_text(text, encoding="utf-8")
        app = SimulationContext.from_yaml(path).with_stats(stats)
        sink, changes = Keep(), []
        app.on_change.append(lambda c: changes.append((c.path, c.new, c.at)))
        app.add_egress(sink)
        with pytest.raises(Exception, match="division by zero") as error:
            app.run(until=200)
        kept = [{**r, "timestamp": None} for r in sink.records]
        return type(error.value), str(error.value), kept, changes

    direct = run()
    by_process(monkeypatch)
    assert direct == run()


def test_only_a_function_without_effects_is_called_ahead():
    order = Template({"n": 1}, name="n")

    def only(task_id):
        return order

    def works(task_id):
        print(task_id)
        return order

    def takes_more(task_id, entity):
        return order

    assert _only_returns(only)
    assert not _only_returns(works) and not _only_returns(takes_more)
    assert not _only_returns(print)


def _missing(**task):
    """A model whose task returns a name that does not exist."""
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", "constant", value=1, spawn="order")

    @app.task(name="order", **task)
    def order(task_id):
        return NO_SUCH_NAME  # noqa: F821

    @app.task(name="after")
    def after(task_id):
        return {"n": task_id}

    return app


@pytest.mark.parametrize("task", [{}, {"next": "after"}], ids=["alone", "next"])
def test_a_name_that_is_missing_fails_each_task_that_returns_it(task):
    sink = Keep()
    app = _missing(**task)
    app.add_egress(sink)
    app.run(until=2.5, on_unhandled_failure="continue")
    assert [r["value"]["status"] for r in sink.records] == ["failed"] * 2

    stopped = Keep()
    app = _missing(**task)
    app.add_egress(stopped)
    with pytest.raises(TaskFailed, match="NO_SUCH_NAME"):
        app.run(until=2.5)
    assert [r["value"]["status"] for r in stopped.records] == ["failed"]


PAYLOAD = None


@pytest.mark.parametrize("task", [{}, {"next": "after"}], ids=["alone", "next"])
def test_a_template_that_its_name_no_longer_means_is_not_written(task, monkeypatch):
    monkeypatch.setitem(globals(), "PAYLOAD", Template({"v": "old"}))
    app = SimulationContext(sim_id="Shop", factor=0)
    app.add_arrival("orders", "constant", value=1, spawn="order")

    @app.task(name="order", **task)
    def order(task_id):
        return PAYLOAD

    @app.task(name="after")
    def after(task_id):
        return {"n": task_id}

    @app.add_process
    def change(context):
        yield context.env.timeout(1.5)
        monkeypatch.setitem(globals(), "PAYLOAD", Template({"v": "new"}))

    sink = Keep()
    app.add_egress(sink)
    app.run(until=3.5)
    found = [r["value"]["v"] for r in sink.records if "v" in r["value"]]
    assert found == ["old", "new", "new"]
