"""`explain` through child flows, and between scenario steps.

A task that waits for all of its child flows passes its rate on to each child and to
what follows it, with no Poisson flow after it. Between scenario steps each resource
has its work and its units, and the run has one ratio. Runs agree with both.
"""

from pathlib import Path

import pytest

from desflow import SimulationContext
from desflow.explain import intervals
from desflow.explain.render import render_terminal

CHILDREN = """\
simulation: {{sim_id: S, factor: 0, random_seed: 1}}
resources: {{a: {{current_cap: 2, max_cap: 2}}, b: {{current_cap: 1}}, c: {{current_cap: 1}}}}
services:
  first: {{dist: exponential, rate: 1.0}}
  second: {{dist: exponential, rate: 2.0}}
  last: {{dist: exponential, rate: 1.0}}
arrivals: {{orders: {{dist: exponential, rate: 0.5, spawn: split}}}}
tasks:
  split: {{payload: {{}}, wait: {wait}, next: close}}
  pick: {{payload: {{}}, service: first, resource: a, next: check}}
  check: {{payload: {{}}, service: second, resource: b}}
  bill: {{payload: {{}}, service: second, resource: a}}
  close: {{payload: {{}}, service: last, resource: c}}
run: {{until: 40000}}
"""
BOTH = "{all: {goods: {task: pick}, money: {task: bill}}}"


def _load(tmp_path: Path, text: str) -> SimulationContext:
    path = tmp_path / "model.yaml"
    path.write_text(text)
    return SimulationContext.from_yaml(path)


def _compared(explanation) -> dict:
    return {(c.node, c.measure): c for c in explanation.verification.comparisons}


def test_rates_pass_through_a_wait_for_all_child_flows_and_a_run_agrees(tmp_path):
    context = _load(tmp_path, CHILDREN.format(wait=BOTH))
    explanation = context.analyze(verify=True, replications=5)
    assert {t.name: t.rate for t in explanation.tasks} == pytest.approx(
        dict.fromkeys(("split", "pick", "check", "bill", "close"), 0.5)
    )
    use = {r.name: r.utilization for r in explanation.resources}
    assert use == pytest.approx({"a": 0.375, "b": 0.25, "c": 0.5})
    found = _compared(explanation)
    for key in [(name, "utilization") for name in "abc"] + [("orders", "throughput")]:
        assert found[key].differs is False, found[key]


def test_no_wait_is_exact_after_a_join(tmp_path):
    """The flow out of a join is not Poisson, so `close` has no exact wait."""
    explanation = _load(tmp_path, CHILDREN.format(wait=BOTH)).analyze()
    assert [r.wait for r in explanation.resources] == [None, None, None]
    assert all("Poisson" in r.wait_reason for r in explanation.resources[1:])


@pytest.mark.parametrize("service", ["exponential, rate: 1.0", "constant, value: 1"])
def test_a_task_that_joins_and_uses_a_resource_has_no_wait(tmp_path, service):
    """The task asks for its unit when its child ends, not when the order arrives."""
    explanation = _load(
        tmp_path,
        f"""\
simulation: {{sim_id: S, factor: 0}}
resources: {{desk: {{current_cap: 1}}}}
services: {{work: {{dist: {service}}}, test: {{dist: exponential, rate: 1}}}}
arrivals: {{orders: {{dist: exponential, rate: 0.5, spawn: pack}}}}
tasks:
  pack: {{payload: {{}}, wait: {{task: side}}, service: work, resource: desk}}
  side: {{payload: {{}}, service: test}}
""",
    ).analyze()
    desk = explanation.resources[0]
    assert desk.utilization == pytest.approx(0.5) and desk.wait is None


@pytest.mark.parametrize(
    "wait",
    [
        "{any: {goods: {task: pick}, money: {task: bill}}}",
        "{all: {goods: {task: pick}, late: {timeout: 5}}}",
        "{all: {goods: {task: pick}, desk: {request: b}}}",
        "{each: 2, branch: {task: pick}}",
    ],
)
def test_any_other_wait_for_a_child_flow_stays_a_feature(tmp_path, wait):
    explanation = _load(tmp_path, CHILDREN.format(wait=wait)).analyze()
    split = next(n for n in explanation.graph.nodes if n.id == "task:split")
    assert not split.joins and "wait" in split.features
    assert next(t for t in explanation.tasks if t.name == "pick").rate is None


REPAIRS = """\
simulation: {sim_id: Repairs, factor: 0, random_seed: 42}
resources: {technicians: {current_cap: 0, max_cap: 3}}
services:
  diagnosing: {dist: lognormal, mean: 20 min, std: 10 min}
  waiting_for_part: {dist: uniform, low: 1 day, high: 3 days}
  repairing: {dist: lognormal, mean: 1 hour, std: 30 min}
  testing: {dist: triangular, low: 10 min, mode: 15 min, high: 30 min}
arrivals:
  laptops: {dist: exponential, rate: 0.0010416666666666667, spawn: diagnose, active: false, off_mode: restart}
tasks:
  diagnose: {payload: {}, service: diagnosing, resource: technicians, next: {weights: {order_part: 8, repair: 2}}}
  order_part: {payload: {}, service: waiting_for_part, next: repair}
  repair: {payload: {}, service: repairing, resource: technicians, next: test}
  test: {payload: {}, service: testing, resource: technicians, next: {weights: {done: 9, repair: 1}}}
  done: {payload: {}}
scenario:
  - {at: 9 hours, activate: laptops}
  - {at: 9 hours, path: Repairs.resources.technicians.current_cap, value: 3}
  - {at: 17 hours, deactivate: laptops}
  - {at: 17 hours, path: Repairs.resources.technicians.current_cap, value: 0}
run: {until: 1 day}
"""


def test_the_repair_desk_has_more_work_than_its_technicians_can_do(tmp_path):
    """107 minutes for each of 30 laptops is 53.5 hours, for 3 technicians of 8 hours."""
    explanation = _load(tmp_path, REPAIRS).analyze()
    assert [(i.start, i.end) for i in explanation.intervals] == [
        (0, 32400),
        (32400, 61200),
        (61200, 86400),
    ]
    assert [i.arrivals["laptops"] for i in explanation.intervals] == pytest.approx(
        [0, 1 / 960, 0]
    )
    assert [i.loads[0].overloaded for i in explanation.intervals] == [
        False,
        True,
        False,
    ]
    load = explanation.run_loads[0]
    assert load.work == pytest.approx(30 * (20 + 60 / 0.9 + 55 / 3 / 0.9) * 60)
    assert load.capacity == 24 * 3600
    assert load.load == pytest.approx(2.23, abs=0.005)
    assert explanation.bottleneck == "technicians"
    reason = explanation.arrivals[0].reason
    assert explanation.arrivals[0].rate is None
    assert "scenario steps" in reason and "intervals" in reason
    assert explanation.resources[0].wait is None
    text = render_terminal(explanation, width=100)
    assert " 2.23" in text and "overloaded" in text and "closed" in text


STEPS = """\
simulation: {{sim_id: S, factor: 0, random_seed: 3{start}}}
resources: {{desk: {{current_cap: 1, max_cap: 4}}}}
services: {{work: {{dist: exponential, rate: 1.0}}}}
arrivals: {{orders: {{dist: exponential, rate: 0.4, spawn: serve{arrival}}}}}
tasks: {{serve: {{payload: {{}}, service: work, resource: desk{task}}}}}
scenario:
{steps}
{run}
"""
BUSY = """\
  - {at: 20000, path: S.arrival.orders.rate, value: 1.5}
  - {at: 20000, path: S.resources.desk.current_cap, value: 3}
  - {at: 40000, path: S.service.work.rate, value: 3.0}
  - {at: 40000, record: {note: faster}}"""


def _steps(tmp_path, steps=BUSY, run="run: {until: 50000, drain: true}", **fields):
    values = {"start": "", "arrival": "", "task": "", **fields}
    return _load(tmp_path, STEPS.format(steps=steps, run=run, **values))


@pytest.mark.parametrize("start", ["", ", warmup: 10000", ", initial_time: -1000"])
def test_a_run_agrees_with_the_mean_of_the_intervals(tmp_path, start):
    units = "  - {at: 0, path: S.resources.desk.current_cap, value: 3}\n"
    context = _steps(tmp_path, units + BUSY, start=start)
    explanation = context.analyze(verify=True, replications=5)
    loads = [i.loads[0] for i in explanation.intervals]
    assert [x.work for x in loads] == pytest.approx([0.4, 1.5, 0.5])
    assert [x.capacity for x in loads] == [3, 3, 3]
    found = _compared(explanation)
    for key in (("desk", "utilization"), ("orders", "throughput")):
        assert found[key].differs is False, found[key]
    assert found[("desk", "queue_length")].analytical is None
    assert found[("serve", "wait")].analytical is None


@pytest.mark.parametrize("value", [0, 1])
def test_a_closed_or_overloaded_interval_leaves_the_utilisation_uncompared(
    tmp_path, value
):
    steps = (
        "  - {at: 1000, path: S.arrival.orders.rate, value: 1.5}\n"
        f"  - {{at: 1000, path: S.resources.desk.current_cap, value: {value}}}\n"
        "  - {at: 2000, path: S.resources.desk.current_cap, value: 4}"
    )
    context = _steps(tmp_path, steps, "run: {until: 4000}")
    found = _compared(context.analyze(verify=True))
    use = found[("desk", "utilization")]
    assert use.analytical is None
    assert ("closed" if value == 0 else "overloaded") in use.reason
    assert "set run.drain" in found[("orders", "throughput")].reason


@pytest.mark.parametrize(
    "steps, fields",
    [
        ("  - {at: 5, interrupt: {task: serve}}", {"task": ", on_interrupt: abandon"}),
        (
            "  - {at: 5, path: S.arrival.orders.rate, "
            "value: {gen: uniform, low: 0.1, high: 0.2}}",
            {},
        ),
        (BUSY, {"task": ", deactivate: orders"}),
        ("  - {at: 5, record: {note: nothing}}", {}),
    ],
    ids=["interrupt", "generated value", "a task turns it off", "record only"],
)
def test_a_change_the_steps_do_not_show_gives_no_intervals(tmp_path, steps, fields):
    explanation = _steps(tmp_path, steps, **fields).analyze()
    assert explanation.intervals == [] and explanation.run_loads == []


@pytest.mark.parametrize(
    "run, fields, reason",
    [
        ("", {}, "the run has no end"),
        ("run: {until: 50000, stop: {condition: 't > 9'}}", {}, "run.stop"),
        ("run: {until: 50000}", {"arrival": ", initial: 5"}, "initial"),
        ("run: {until: 50000}", {"task": ", patience: 5"}, "patience"),
    ],
    ids=["no end", "stop", "initial", "patience"],
)
def test_a_run_load_that_is_not_known_says_why(tmp_path, run, fields, reason):
    explanation = _steps(tmp_path, run=run, **fields).analyze()
    load = explanation.run_loads[0]
    assert load.load is None and reason in load.reason
    assert f"load of desk over the run: {load.reason}" in render_terminal(
        explanation, width=200
    )


def test_a_step_at_the_end_never_applies_and_steps_that_change_nothing_join(tmp_path):
    steps = (
        "  - {at: 100, path: S.resources.desk.current_cap, value: 1}\n"
        "  - {at: 200, path: S.resources.desk.current_cap, value: 2}\n"
        "  - {at: 1000, path: S.resources.desk.current_cap, value: 4}"
    )
    explanation = _steps(tmp_path, steps, "run: {until: 1000}").analyze()
    assert [(i.start, i.end, i.loads[0].capacity) for i in explanation.intervals] == [
        (0, 200, 1),
        (200, 1000, 2),
    ]


def test_a_long_table_keeps_the_rows_with_the_most_load(tmp_path):
    steps = "\n".join(
        f"  - {{at: {n * 100}, path: S.arrival.orders.rate, value: {0.1 + n / 100}}}"
        for n in range(1, 40)
    )
    explanation = _steps(tmp_path, steps, "run: {until: 4000}").analyze()
    text = render_terminal(explanation, width=100)
    assert "the 24 of 40 rows with the most work" in text
    assert " 3900 " in text and " 200 " not in text


TWO = """\
simulation: {{sim_id: S, factor: 0, random_seed: 3}}
resources: {{a: {{current_cap: 1, max_cap: 4}}, b: {{current_cap: 1, max_cap: 4}}}}
services: {{work: {{dist: exponential, rate: 1.0}}}}
arrivals: {{orders: {{{gaps}, spawn: first}}}}
tasks:
  first: {{payload: {{}}, service: work, resource: a, next: second}}
  second: {{payload: {{}}, service: work, resource: b}}
scenario:
{steps}
run: {{until: 20000, drain: {drain}}}
"""
EXPONENTIAL = "dist: exponential, rate: 0.4"
RATE = "path: S.arrival.orders.rate, value: "
UNITS = "path: S.resources.{}.current_cap, value: "


def _two(tmp_path, steps, gaps=EXPONENTIAL, drain="true"):
    lines = "\n".join(f"  - {{{step}}}" for step in steps)
    return _load(tmp_path, TWO.format(steps=lines, gaps=gaps, drain=drain))


@pytest.mark.parametrize(
    "steps, measure, reason",
    [
        ([f"at: 10000, {RATE}1.5"], "utilization", "a is overloaded from 10000 s"),
        ([f"at: 10000, {RATE}1.0"], "utilization", "a is overloaded from 10000 s"),
        (
            [f"at: 10000, {UNITS.format('a')}0"],
            "utilization",
            "a is closed from 10000 s",
        ),
        ([f"at: 10000, {UNITS.format('b')}4"], "utilization", "its units change"),
        (
            [f"at: 10000, {UNITS.format('a')}0"],
            "throughput",
            "a has no units at the end of the run",
        ),
    ],
    ids=["overloaded before it", "full", "closed before it", "more units", "shut"],
)
def test_work_that_moves_between_intervals_is_not_compared(
    tmp_path, steps, measure, reason
):
    explanation = _two(tmp_path, steps).analyze(verify=True)
    row = _compared(explanation)["b" if measure == "utilization" else "orders", measure]
    assert row.analytical is None and row.reason.startswith(reason)


def test_a_drain_with_a_limit_is_named(tmp_path):
    context = _two(tmp_path, [f"at: 10000, {RATE}0.5"], drain="{limit: 100}")
    row = _compared(context.analyze(verify=True))["orders", "throughput"]
    assert "a drain with a limit does not prevent it" in row.reason


def test_the_time_in_a_task_that_few_entities_of_one_arrival_reach(tmp_path):
    text = """\
simulation: {sim_id: S, factor: 0}
services: {slow: {dist: constant, value: 100}}
arrivals:
  few: {dist: exponential, rate: 0.01, spawn: long}
  many: {dist: exponential, rate: 0.1, spawn: choose}
tasks:
  choose: {payload: {}, next: {weights: {long: 1, other: 9}}}
  long: {payload: {}, service: slow}
  other: {payload: {}}
scenario: [{at: 500, path: S.arrival.few.rate, value: 0.02}]
run: {until: 1000}
"""
    explanation = _load(tmp_path, text).analyze()
    # Each entity of `few` is served for all 100 seconds
    assert intervals._time_in(explanation, ["long"]) == pytest.approx(100)


OPEN = ["at: 100, activate: orders", "at: 500, deactivate: orders"]
AGAIN = ["at: 500, deactivate: orders", "at: 500, activate: orders"]


@pytest.mark.parametrize(
    "steps, gaps, known",
    [
        ([f"at: 10000, {RATE}0.6"], "dist: exponential, rate: 0.0001", [True, False]),
        ([f"at: 0, {RATE}0.6"], "dist: exponential, rate: 0.0001", [True]),
        (
            [
                f"at: 10000, {RATE}0.6",
                "at: 10000, deactivate: orders",
                "at: 10000, activate: orders",
            ],
            "dist: exponential, rate: 0.0001, off_mode: restart",
            [True, True],
        ),
        (OPEN, "dist: exponential, rate: 0.01, active: false", [True] * 3),
        (OPEN, "dist: constant, value: 300, active: false", [True, False, True]),
        (
            OPEN,
            "dist: constant, value: 300, active: false, off_mode: restart",
            [True, False, True],
        ),
        (OPEN, "dist: constant, value: 1.5, active: false", [True] * 3),
        (OPEN, "dist: constant, value: 7, active: false", [True, False, True]),
        (AGAIN, "dist: constant, value: 300, off_mode: restart", [True, False]),
        (AGAIN, "dist: constant, value: 1.5, off_mode: restart", [True, True]),
    ],
    ids=[
        "a long gap before the step",
        "a step at the start",
        "drawn again",
        "exponential",
        "constant",
        "constant, drawn again",
        "a short constant",
        "a constant above 1 percent",
        "off and on at one time",
        "a short constant off and on",
    ],
)
def test_a_gap_drawn_before_a_step_can_leave_the_rate_unknown(
    tmp_path, steps, gaps, known
):
    explanation = _two(tmp_path, steps, gaps).analyze(verify=True, replications=5)
    rates = [i.arrivals["orders"] for i in explanation.intervals]
    assert [rate is not None for rate in rates] == known
    row = _compared(explanation)["orders", "throughput"]
    if all(known):
        assert row.differs is False, row
    else:
        assert "keeps a gap" in explanation.run_loads[0].reason
        assert row.analytical is None and "not known before a run" in row.reason


@pytest.mark.parametrize(
    "change",
    [
        (
            "  first: {dist: exponential, rate: 1.0}",
            "  first: {dist: constant, value: 5}",
        ),
        ("resource: b}", "resource: b, fail: 't % 2 < 1'}"),
        ("resource: b}", "resource: b, patience: 1}"),
    ],
    ids=["overloaded", "fail", "patience"],
)
def test_a_problem_in_a_child_flow_reaches_the_task_that_waits(tmp_path, change):
    text = CHILDREN.format(wait=BOTH)
    assert text.count(change[0]) == 1
    explanation = _load(tmp_path, text.replace(*change)).analyze()
    rates = {t.name: t.rate for t in explanation.tasks}
    assert rates["split"] is None and rates["close"] is None
    # The other child flow starts before the wait
    assert rates["bill"] == pytest.approx(0.5)


def test_a_shared_station_passes_a_poisson_flow_on_only_from_poisson_inputs(tmp_path):
    explanation = _load(
        tmp_path,
        """\
simulation: {sim_id: S, factor: 0}
resources: {a: {current_cap: 4}, b: {current_cap: 1}}
services: {work: {dist: exponential, rate: 1.0}, last: {dist: exponential, rate: 1.0}}
arrivals:
  orders: {dist: exponential, rate: 0.2, spawn: split}
  walk: {dist: exponential, rate: 0.5, spawn: w}
tasks:
  split: {payload: {}, spawn: {task: pick}}
  pick: {payload: {}, service: work, resource: a}
  w: {payload: {}, service: work, resource: a, next: y}
  y: {payload: {}, service: last, resource: b}
""",
    ).analyze()
    b = next(r for r in explanation.resources if r.name == "b")
    assert b.utilization == pytest.approx(0.5) and b.wait is None


def test_a_wait_for_a_child_flow_is_not_a_wait_of_0_for_a_resource(tmp_path):
    text = CHILDREN.format(wait="{task: pick}, service: last, resource: d").replace(
        "resources: {", "resources: {d: {current_cap: .inf}, "
    )
    explanation = _load(tmp_path, text).analyze()
    d = next(r for r in explanation.resources if r.name == "d")
    assert d.wait is None and "waits for its child flows" in d.wait_reason


def test_a_drain_does_not_lower_the_measured_averages(tmp_path):
    """A drain runs on for 5000 s with nothing to do at the desk."""
    explanation = _load(
        tmp_path,
        """\
simulation: {sim_id: S, factor: 0, random_seed: 5}
resources: {desk: {current_cap: 1}}
services: {work: {dist: exponential, rate: 1.0}, rest: {dist: constant, value: 5000}}
arrivals: {orders: {dist: exponential, rate: 0.3, spawn: serve}}
tasks:
  serve: {payload: {}, service: work, resource: desk, next: wait_there}
  wait_there: {payload: {}, service: rest}
run: {until: 20000, drain: true}
""",
    ).analyze(verify=True, replications=5)
    found = _compared(explanation)
    for measure in ("utilization", "queue_length"):
        assert found["desk", measure].differs is False, found["desk", measure]


@pytest.mark.parametrize("drain", ["true", "{limit: 5000}"])
def test_work_of_the_warm_up_that_a_drain_finishes_is_not_compared(tmp_path, drain):
    text = f"""\
simulation: {{sim_id: S, factor: 0, random_seed: 5, warmup: 10000}}
resources: {{desk: {{current_cap: 1}}}}
services: {{work: {{dist: exponential, rate: 1.0}}, rest: {{dist: constant, value: 5000}}}}
arrivals: {{orders: {{dist: exponential, rate: 0.3, spawn: rests}}}}
tasks:
  rests: {{payload: {{}}, service: rest, next: serve}}
  serve: {{payload: {{}}, service: work, resource: desk}}
run: {{until: 20000, drain: {drain}}}
"""
    explanation = _load(tmp_path, text).analyze(verify=True, replications=5)
    found = _compared(explanation)
    for key in (("desk", "utilization"), ("orders", "throughput")):
        assert "came in the warm-up" in found[key].reason
        assert found[key].measured is not None


def test_a_child_flow_that_never_ends_reaches_the_task_that_waits(tmp_path):
    text = CHILDREN.format(wait=BOTH).replace(
        "resource: b}", "resource: b, next: pick}"
    )
    explanation = _load(tmp_path, text).analyze()
    rates = {t.name: t.rate for t in explanation.tasks}
    assert rates["pick"] is None
    assert rates["split"] is None and rates["close"] is None
    assert rates["bill"] == pytest.approx(0.5)


def test_a_task_that_is_a_child_flow_and_a_spawn_comes_after_the_wait(tmp_path):
    text = CHILDREN.format(wait=BOTH + ", spawn: {task: bill}")
    assert text.count("resource: b}") == 1
    text = text.replace("resource: b}", "resource: b, fail: 't % 2 < 1'}")
    rates = {t.name: t.rate for t in _load(tmp_path, text).analyze().tasks}
    assert rates["bill"] is None


def test_an_arrival_that_waits_for_first_at_has_no_rate(tmp_path):
    step = "  - {at: 20000, path: S.arrival.orders.rate, value: 0.2}"
    context = _steps(tmp_path, step, arrival=", first_at: 9000")
    explanation = context.analyze()
    assert explanation.run_loads[0].load is None
    assert "waits for first_at" in explanation.run_loads[0].reason


def test_a_later_task_gives_the_reason_of_the_arrival(tmp_path):
    text = LATE.format(part=1, first=0.1, second=0.2, warmup=0, drain="")
    text = text.replace("spawn: wait", "spawn: wait, first_at: 1000")
    assert "waits for first_at" in _load(tmp_path, text).analyze().run_loads[0].reason


LATE = """\
simulation: {{sim_id: S, factor: 0, random_seed: 3, warmup: {warmup}}}
resources: {{desk: {{current_cap: 2}}}}
services: {{work: {{dist: exponential, rate: 1.0}}, part: {{dist: constant, value: {part}}}}}
arrivals: {{orders: {{dist: exponential, rate: {first}, spawn: wait}}}}
tasks:
  wait: {{payload: {{}}, service: part, next: fix}}
  fix: {{payload: {{}}, service: work, resource: desk}}
scenario:
  - {{at: 10000, path: S.arrival.orders.rate, value: {second}}}
run: {{until: 20000{drain}}}
"""


@pytest.mark.parametrize(
    "part, first, second, warmup, drain, compared",
    [
        (5000, 0.8, 0.1, 10000, "", False),
        (5000, 0.1, 0.8, 0, "", False),
        # Work goes from one interval to the next, and all of it is measured
        (5000, 0.8, 0.1, 0, ", drain: true", True),
        (1, 0.8, 0.1, 10000, "", True),
    ],
)
def test_work_that_reaches_a_resource_late_is_compared_only_when_it_is_measured(
    tmp_path, part, first, second, warmup, drain, compared
):
    text = LATE.format(
        part=part, first=first, second=second, warmup=warmup, drain=drain
    )
    explanation = _load(tmp_path, text).analyze(verify=True, replications=5)
    row = _compared(explanation)["desk", "utilization"]
    if compared:
        assert row.differs is False, row
    else:
        assert row.analytical is None and "the tasks before it take long" in row.reason


BEFORE = """\
simulation: {{sim_id: S, factor: 0, random_seed: 7}}
resources: {{desk: {{current_cap: 4}}, other: {{current_cap: 1, max_cap: 2}}}}
services: {{travel: {{dist: constant, value: {travel}}}, serve: {{dist: constant, value: 20}}}}
arrivals: {{orders: {{dist: exponential, mean: 10, spawn: {spawn}}}}}
tasks:
  go: {{service: travel, payload: null{next}}}
  serve: {{service: serve, resource: desk, payload: {{}}}}
{more}
scenario:
  - {step}
run: {{until: 10 h}}
"""


@pytest.mark.parametrize(
    "fields",
    [
        {
            "travel": 10,
            "spawn": "go",
            "next": ", next: serve",
            "more": "",
            "step": "{at: 10 min, path: S.service.travel.value, value: 3600}",
        },
        {
            "travel": 3600,
            "spawn": "order",
            "next": "",
            "more": "  order: {wait: {all: {a: {task: go}}}, payload: null, next: serve}",
            "step": "{at: 5 h, path: S.resources.other.current_cap, value: 2}",
        },
    ],
    ids=["a step makes it long", "in a child flow"],
)
def test_a_long_task_before_a_resource_is_found(tmp_path, fields):
    explanation = _load(tmp_path, BEFORE.format(**fields)).analyze(verify=True)
    row = _compared(explanation)["desk", "utilization"]
    assert row.analytical is None and "the tasks before it take long" in row.reason


def test_a_restart_forgets_the_gap_of_an_earlier_rate(tmp_path):
    """The arrival is turned off and on after its rate has changed."""
    steps = [
        f"at: 10000, {RATE}0.6",
        "at: 15000, deactivate: orders",
        "at: 15000, activate: orders",
    ]
    gaps = "dist: exponential, rate: 0.0001, off_mode: restart"
    explanation = _two(tmp_path, steps, gaps).analyze()
    rates = [i.arrivals["orders"] for i in explanation.intervals]
    assert [rate is not None for rate in rates] == [True, False, True]
