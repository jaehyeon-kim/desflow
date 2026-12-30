"""The check of the handles that the expressions of a blueprint read."""

from collections import Counter

import pytest

from desflow import SimulationContext
from desflow.blueprint import models
from desflow.blueprint.loader import BlueprintError

MODEL = """
simulation: {sim_id: S, factor: 0, random_seed: 1}
arrivals: {jobs: {dist: constant, value: 5, max_events: 3, spawn: work}}
tasks:
"""


def load(folder, text):
    (folder / "model.yaml").write_text(MODEL + text, encoding="utf-8")
    return SimulationContext.from_yaml(folder / "model.yaml")


def handles_read(monkeypatch):
    """Counts how often the names that a task opens are read."""
    read = Counter()
    real = models.Task.handles

    def handles(task):
        read["times"] += 1
        return real(task)

    monkeypatch.setattr(models.Task, "handles", handles)
    return read


def chain(tasks, expressions):
    values = ", ".join(
        f'v{n}: {{gen: expr, expr: "t + {n}"}}' for n in range(expressions)
    )
    return "".join(
        f"  {'work' if n == 0 else f'work{n}'}: {{payload: {{{values}}}, "
        f"next: work{n + 1}}}\n"
        for n in range(tasks)
    ) + (f"  work{tasks}: {{payload: {{e: x}}}}\n")


def test_an_expression_without_a_handle_does_not_go_over_the_tasks(
    tmp_path, monkeypatch
):
    read = handles_read(monkeypatch)
    load(tmp_path, chain(20, 1))
    few, read["times"] = read["times"], 0
    load(tmp_path, chain(20, 30))
    assert read["times"] == few


def test_a_handle_that_no_task_opens_is_refused(tmp_path):
    opened = """
  work:
    open: {bell: {timeout: 3}}
    wait: {timeout: 4}
    payload: {rang: {gen: expr, expr: "handle.NAME.processed"}}
"""
    load(tmp_path, opened.replace("NAME", "bell"))
    with pytest.raises(BlueprintError, match="handle.bel names no handle.*'bell'"):
        load(tmp_path, opened.replace("NAME", "bel"))
