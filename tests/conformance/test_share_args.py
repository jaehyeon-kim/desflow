"""`share_args: true` on a task branch: a child flow reads and writes the arguments of the
flow that waits for it."""

import pytest

from desflow import SimulationContext
from desflow.values import Template
from tests.conformance.harness import run_builder, run_yaml_text

YAML = """
simulation: {{sim_id: S, factor: 0, random_seed: 1}}
arrivals:
  boxes: {{gap: 1, max_events: 1, spawn: open_box}}
tasks:
  open_box:
    payload: null
    {start}
    next: check
  check:
    payload: null
    wait:
      all:
        weigh: {{task: weigh, {shared}}}
        label: {{task: label, share_args: true}}
    next: close_box
  weigh:
    payload: {{seen: {{gen: expr, expr: arg.size}}}}
    set_args: {{weight: 7}}
  label:
    payload: null
    set_args: {{text: fragile}}
  close_box:
    payload:
      weight: {{gen: expr, expr: arg.weight}}
      text: {{gen: expr, expr: arg.text}}
run: {{until: 10}}
"""


def yaml_values(folder, shared, start="set_args: {size: 3}"):
    outcome = run_yaml_text(folder, YAML.format(shared=shared, start=start), {})
    if outcome.error is not None:
        raise outcome.error
    return [each["value"] for each in outcome.records if "path_id" not in each]


def named(values, *names):
    found = [v for v in values if isinstance(v, dict) and names[0] in v]
    return [{n: v[n] for n in names} for v in found]


def test_a_child_flow_reads_and_writes_the_arguments_of_its_parent(tmp_path):
    values = yaml_values(tmp_path, "share_args: true")
    assert named(values, "seen") == [{"seen": 3}]
    assert named(values, "weight", "text") == [{"weight": 7, "text": "fragile"}]


def test_a_child_flow_that_does_not_share_keeps_its_own(tmp_path):
    with pytest.raises(Exception, match="no argument 'weight'"):
        yaml_values(
            tmp_path, "share_args: false, args: {size: {gen: expr, expr: arg.size}}"
        )


def test_a_parent_without_arguments_gets_those_that_the_child_writes(tmp_path):
    text = YAML.replace("seen: {{gen: expr, expr: arg.size}}", "seen: 0")
    outcome = run_yaml_text(
        tmp_path, text.format(shared="share_args: true", start="attributes: []"), {}
    )
    assert outcome.error is None
    values = [each["value"] for each in outcome.records if "path_id" not in each]
    assert named(values, "weight") == [{"weight": 7}]


def test_the_children_of_a_group_share_the_arguments_too(tmp_path):
    text = """
simulation: {sim_id: S, factor: 0, random_seed: 1}
arrivals:
  boxes: {gap: 1, max_events: 1, spawn: count}
tasks:
  count:
    payload: null
    set_args: {total: 0}
    next: fill
  fill:
    payload: null
    wait: {all: {items: {each: 3, branch: {task: add, share_args: true}}}}
    next: done
  add:
    payload: null
    set_args: {total: {gen: expr, expr: arg.total + 1}}
  done:
    payload: {total: {gen: expr, expr: arg.total}}
run: {until: 10}
"""
    outcome = run_yaml_text(tmp_path, text, {})
    assert outcome.error is None
    values = [each["value"] for each in outcome.records if "path_id" not in each]
    assert named(values, "total") == [{"total": 3}]


def test_the_builder_shares_them_too():
    app = SimulationContext(sim_id="S", factor=0, random_seed=1)

    @app.task(
        set_args={"size": 3},
        next="check",
    )
    def open_box(task_id):
        return None

    @app.task(wait={"task": "weigh", "share_args": True}, next="close_box")
    def check(task_id):
        return None

    @app.task(set_args={"weight": 7})
    def weigh(task_id):
        return Template({"seen": {"gen": "expr", "expr": "arg.size"}}, name="seen")

    @app.task()
    def close_box(task_id):
        return Template({"weight": {"gen": "expr", "expr": "arg.weight"}}, name="w")

    app.add_arrival("boxes", gap=1, max_events=1, spawn="open_box")
    values = [each["value"] for each in run_builder(app, 10) if "path_id" not in each]
    assert named(values, "seen") == [{"seen": 3}]
    assert named(values, "weight") == [{"weight": 7}]


@pytest.mark.parametrize(
    "branch, message",
    [
        ({"task": "a", "share_args": True, "args": {"x": 1}}, "not both"),
        ({"task": "a", "share_args": "yes"}, "true or false"),
        ({"task": "a", "share_args": True, "where": "x"}, "true or false"),
    ],
)
def test_the_builder_refuses_a_branch_that_is_not_clear(branch, message):
    app = SimulationContext(sim_id="S", factor=0)
    with pytest.raises(ValueError, match=message):
        app.task(wait=branch)(lambda task_id: None)


def test_yaml_refuses_both(tmp_path):
    with pytest.raises(ValueError, match="not both"):
        yaml_values(tmp_path, "share_args: true, args: {size: 1}")
