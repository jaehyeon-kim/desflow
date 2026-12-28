"""A plain `lookup` of one field reads a list of that field's values, and gives what a
read of the rows gives."""

import asyncio
import queue

import pytest

from desflow import SimulationContext
from desflow.connectors.egress.base import BaseEgress
from desflow.values import Template
from desflow.values.runtime import ValueRuntime, _Rows

BLUEPRINT = """
simulation: {{sim_id: Shop, factor: 0, random_seed: 7}}
arrivals:
  customers: {{dist: exponential, rate: 1, spawn: customer}}
  orders: {{dist: exponential, rate: 2, spawn: order}}
tasks:
  customer:
    history: {history}
    payload: {customer}
  order:
    payload:
      found: {{gen: lookup, task: customer, path: {path}{more}}}
"""


class Keep(BaseEgress):
    def __init__(self):
        self.records = []

    async def run(self, egress_queue):
        while True:
            try:
                self.records.extend(egress_queue.get_nowait())
            except queue.Empty:
                await asyncio.sleep(0.01)


def run(tmp_path, customer, path="id", more="", history=1000):
    """The records of the model, and the values of the columns that were kept."""
    file = tmp_path / "shop.yaml"
    file.write_text(
        BLUEPRINT.format(customer=customer, path=path, more=more, history=history)
    )
    app, sink = SimulationContext.from_yaml(file), Keep()
    app.add_egress(sink)
    app.run(until=400)
    rows = app.values._kept["customer"]
    for field, cells in rows._columns.items():
        assert cells == [row[field] for _, row in rows.entries]
    found = [(r["sim_ts"], r["key"], r["value"]) for r in sink.records]
    return found, {field: len(cells) for field, cells in rows._columns.items()}


CASES = {
    "one field": (dict(customer="{id: {gen: sequence}}"), True),
    # Rows leave at the front, and the list is cut now and then
    "a short history": (dict(customer="{id: {gen: sequence}}", history=20), True),
    "a history of one": (dict(customer="{id: {gen: sequence}}", history=1), True),
    "null in some rows": (
        dict(customer="{id: {gen: sequence, null_rate: 0.3}}"),
        True,
    ),
    "null in place of some": (
        dict(customer="{id: {gen: sequence}}", more=", null_rate: 0.3"),
        False,
    ),
    "a list in the field": (
        dict(customer="{id: [{gen: sequence}, 2]}"),
        False,
    ),
    "a list in some rows": (
        dict(customer="{id: {gen: one_of, choices: [1, 2, 3, [4, 5]]}}"),
        False,
    ),
    "a field in a mapping": (
        dict(customer="{id: {n: {gen: sequence}}}", path="id.n"),
        False,
    ),
    "the latest rows first": (
        dict(customer="{id: {gen: sequence}}", more=", strategy: last"),
        False,
    ),
}


@pytest.mark.parametrize("case", CASES)
def test_a_column_gives_what_the_rows_give(case, tmp_path, monkeypatch):
    settings, has_column = CASES[case]
    found, columns = run(tmp_path, **settings)
    assert bool(columns) is has_column
    monkeypatch.setattr(ValueRuntime, "cells_of", lambda self, node: None)
    expected, none = run(tmp_path, **settings)
    assert not none
    assert found == expected
    assert sum("orders" in key for _, key, _ in found) > 300


def test_a_field_that_some_rows_lack_raises_the_same_error(tmp_path, monkeypatch):
    settings = dict(customer="{n: 1, id: {gen: sequence, omit_rate: 0.5}}")
    with pytest.raises(Exception) as column:
        run(tmp_path, **settings)
    monkeypatch.setattr(ValueRuntime, "cells_of", lambda self, node: None)
    with pytest.raises(Exception) as rows:
        run(tmp_path, **settings)
    assert str(column.value) == str(rows.value)
    assert "id" in str(rows.value)


def test_a_column_starts_with_the_rows_kept_so_far():
    rows = _Rows(3, fixed=True)
    for number in range(5):
        rows.add({"n": number})
    cells = rows.column("n")
    rows.add({"n": 5})
    assert cells[rows.start :] == [3, 4, 5]
    assert rows.column("n") is cells
    rows.add({"other": 1})
    assert cells == []
    assert rows.column("n") == []


def test_a_payload_the_users_code_can_change_has_no_column():
    app = SimulationContext(sim_id="s", factor=0, random_seed=1)
    app.add_arrival("customers", dist="constant", value=1, spawn="customer")
    app.add_arrival("orders", dist="constant", value=1.5, spawn="order")
    row = {"id": 0}

    @app.task(name="customer", history=10)
    def customer(task_id):
        row["id"] += 1
        return row

    @app.task(name="order")
    def order(task_id):
        return Template({"found": {"gen": "lookup", "task": "customer", "path": "id"}})

    sink = Keep()
    app.add_egress(sink)
    app.run(until=10)
    assert not app.values._kept["customer"]._columns
    found = [r["value"]["found"] for r in sink.records if "found" in (r["value"] or {})]
    assert found == sorted(found) and found[-1] >= 6
