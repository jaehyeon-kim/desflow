"""A run that starts with entities in the model: waiting, in service, or in the branches
of a task that waits for child flows."""

import json
import statistics

import pytest

from desflow import SimulationContext
from tests.conformance.harness import run_builder, run_yaml_text

SHOP = """
simulation: {sim_id: Shop, factor: 0, random_seed: SEED}
resources:
  clerks: RESOURCE
services:
  approve: SERVICE
arrivals:
  orders: {gap: 1000 h, spawn: approve, attributes: {amount: 5, tier: gold}}
start_state:
  entities:
ENTITIES
tasks:
  approve:
    resource: clerks
    service: approve
    attributes: [amount, tier]
    payload: {end: {gen: expr, expr: t}}
run: {until: 10 h}
"""


def shop(entities, *, resource="{current_cap: 1}", service=None, seed=1):
    lines = "\n".join(f"    - {json.dumps(each)}" for each in entities)
    return (
        SHOP.replace("SEED", str(seed))
        .replace("RESOURCE", resource)
        .replace("SERVICE", service or "{dist: constant, value: 60}")
        .replace("ENTITIES", lines)
    )


def run(folder, text):
    outcome = run_yaml_text(folder, text, {})
    assert outcome.error is None, outcome.error
    return outcome.records


def events(records, status=None):
    """The time and the key of each finished record, or of those with a status."""
    found = []
    for each in records:
        value = each.get("value")
        if each.get("stream_type") != "event" or not isinstance(value, dict):
            continue
        if value.get("status") == status:
            found.append((round(each["sim_ts"], 6), each["key"]))
    return found


def test_work_in_service_comes_first_and_the_longest_wait_next(tmp_path):
    records = run(
        tmp_path,
        shop(
            [
                {"key": "late", "task": "approve", "waiting": 10},
                {"key": "early", "task": "approve", "waiting": "20 min"},
                {"key": "busy", "task": "approve", "in_service": 45},
                {"key": "new", "task": "approve"},
            ]
        ),
    )
    ends = [(15, "busy"), (75, "early"), (135, "late"), (195, "new")]
    assert events(records) == ends
    # Only the one that begins the task joins the queue in this run
    assert events(records, "queued") == [(0, "new")]
    assert events(records, "started")[0] == (0, "busy")


def test_the_attributes_are_kept_and_the_others_drawn(tmp_path):
    records = run(
        tmp_path,
        shop(
            [{"key": 7, "task": "approve", "attributes": {"amount": 300}}]
            + [{"key": "none", "task": "approve", "attributes": {"tier": None}}]
        ),
    )
    values = {
        each["key"]: (each["value"]["amount"], each["value"]["tier"])
        for each in records
        if "end" in (each["value"] or {})
    }
    assert values == {"7": (300, "gold"), "none": (5, None)}


def test_the_rest_of_a_service_is_longer_than_what_was_served(tmp_path):
    # An exponential time has no memory, so its rest has the same mean
    service = "{dist: exponential, mean: 100}"
    entities = [
        {"key": f"o{n}", "task": "approve", "in_service": 250} for n in range(2000)
    ]
    text = shop(entities, resource="{current_cap: 2000}", service=service)
    left = [end for end, _ in events(run(tmp_path, text))]
    assert statistics.fmean(left) == pytest.approx(100, abs=3 * 100 / 2000**0.5)
    # A uniform time from 0 to 100 that has gone on for 80 has 0 to 20 left
    text = shop(
        [{**each, "in_service": 80} for each in entities],
        resource="{current_cap: 2000}",
        service="{dist: uniform, low: 0, high: 100}",
    )
    left = [end for end, _ in events(run(tmp_path, text))]
    assert 0 < min(left) and max(left) < 20
    assert statistics.fmean(left) == pytest.approx(10, abs=0.5)


def test_a_service_that_has_gone_on_for_too_long_ends_at_once(tmp_path, caplog):
    entities = [{"key": "stuck", "task": "approve", "in_service": 500}]
    assert events(run(tmp_path, shop(entities))) == [(0, "stuck")]
    assert "none of 1000 service times was as long" in caplog.text


def test_the_named_unit_serves_its_entity_at_its_speed(tmp_path):
    units = "{units: {ana: {speed: 2}, ben: {speed: 1}}}"
    entities = [
        {"key": "a", "task": "approve", "in_service": 20, "unit": "ben"},
        {"key": "b", "task": "approve", "in_service": 20, "unit": "ana"},
    ]
    # 60 seconds of work: 40 are left at speed 1, and 20 of 60 at speed 2
    found = events(run(tmp_path, shop(entities, resource=units)))
    assert found == [(10, "b"), (40, "a")]


def test_no_arrival_takes_a_key_of_the_start_state(tmp_path):
    text = shop(
        [
            {"key": "orders-1", "task": "approve"},
            {"key": "orders-3", "task": "approve"},
        ]
    ).replace("gap: 1000 h", "gap: 1000, max_events: 3")
    keys = [key for _, key in events(run(tmp_path, text))]
    assert keys == ["orders-1", "orders-3", "orders-2", "orders-4", "orders-5"]


BRANCHES = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
resources:
  desk: {current_cap: 1}
arrivals:
  orders: {gap: 1000 h, spawn: checks}
start_state:
  entities:
    - key: order-1
      task: checks
      branches:
        stock: done
        credit: {task: credit, in_service: 20}
        boxes:
          - done
          - {task: seal, waiting: 5, args: {box: 2}}
    - {key: order-2, task: credit, waiting: 50}
tasks:
  checks:
    wait:
      all:
        stock: {task: stock}
        credit: {task: credit}
        boxes: {each: 2, branch: {task: pack, args: {box: {gen: expr, expr: each.index}}}}
    payload: {event_type: checked}
  stock: {service_time: 999, payload: {event_type: stock}}
  credit: {resource: desk, service_time: 60, payload: {event_type: credit}}
  pack: {service_time: 999, payload: null, next: seal}
  seal:
    resource: desk
    service_time: 10
    payload: {event_type: seal, box: {gen: expr, expr: arg.box}}
run: {until: 900}
"""


def test_a_task_goes_on_waiting_for_the_branches_that_are_left(tmp_path):
    records = run(tmp_path, BRANCHES)
    found = [
        (each["sim_ts"], each["key"], each["value"]["event_type"])
        for each in records
        if "event_type" in (each.get("value") or {})
    ]
    assert found == [
        (40, "order-1", "credit"),
        (100, "order-2", "credit"),  # it had waited longer than the box
        (110, "order-1", "seal"),
        (110, "order-1", "checked"),
    ]
    boxes = [each["value"]["box"] for each in records if "box" in each["value"]]
    assert boxes == [2]


def test_a_file_gives_the_same_run(tmp_path):
    entities = [
        {"key": "a", "task": "approve", "in_service": 45},
        {"key": "b", "task": "approve", "waiting": "1 min"},
    ]
    listed = run(tmp_path, shop(entities))
    (tmp_path / "open.jsonl").write_text(
        "\n".join(json.dumps(each) for each in entities) + "\n"
    )
    lines = "\n".join(f"    - {json.dumps(each)}" for each in entities)
    text = shop(entities).replace("  entities:\n" + lines, "  entities: open.jsonl")
    assert events(run(tmp_path, text)) == events(listed)


def ends_of(entities, seed):
    """When each entity ends, in a run without a sink."""
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=seed)
    app.add_resource("clerks", 1)
    app.add_service("approve", dist="gamma", shape=4, scale=15)
    app.add_start_state(entities)
    ends = []

    @app.task(resource_id="clerks", service_id="approve", next="leave")
    def approve(task_id):
        return None

    @app.task()
    def leave(task_id):
        ends.append(app.env.now)

    app.add_arrival("orders", gap=100_000, spawn="approve")
    app.run(until=5000)
    return ends


def test_a_run_that_was_cut_and_continued_ends_like_the_whole_one():
    """The last end of a queue, whole and cut at 150 seconds, over many seeds."""
    whole, continued = [], []
    queue = [{"key": f"o{n}", "task": "approve"} for n in range(6)]
    for seed in range(300):
        ends = ends_of(queue, seed)
        whole.append(ends[-1])
        over = [end for end in ends if end <= 150]
        left = len(ends) - len(over)
        if left:
            begun = over[-1] if over else 0
            state = [{"key": "o0", "task": "approve", "in_service": 150 - begun}]
            state += [
                {"key": f"o{n}", "task": "approve", "waiting": 150}
                for n in range(1, left)
            ]
            continued.append(150 + ends_of(state, 1000 + seed)[-1])
        else:
            continued.append(ends[-1])
    error = sum(statistics.variance(each) / 300 for each in (whole, continued)) ** 0.5
    difference = statistics.fmean(whole) - statistics.fmean(continued)
    assert abs(difference) < 3 * error


def test_the_builder_gives_the_same_records():
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_resource("clerks", 1)
    app.add_service("approve", dist="constant", value=60)
    app.add_start_state(
        [
            {"key": "busy", "task": "approve", "in_service": 45},
            {"key": "next", "task": "approve", "waiting": "5 min"},
        ]
    )

    @app.task(resource_id="clerks", service_id="approve")
    def approve(task_id):
        return {"event_type": "approved"}

    app.add_arrival("orders", gap=100_000, spawn="approve")
    # A second run starts with the same entities
    for _ in range(2):
        assert events(run_builder(app, 1000)) == [(15, "busy"), (75, "next")]


def test_the_time_before_the_run_counts_in_the_statistics():
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_resource("clerks", 1)
    app.add_service("approve", dist="constant", value=60)
    app.with_stats("typical")
    app.add_start_state(
        [
            {"key": "busy", "task": "approve", "in_service": 45},
            {"key": "next", "task": "approve", "waiting": 100},
        ]
    )

    @app.task(resource_id="clerks", service_id="approve")
    def approve(task_id):
        return None

    app.start(until=1000)
    app.advance(1000)
    readings = (
        app.context.env.stats.readings()
        if hasattr(app, "context")
        else (app.env.stats.readings())
    )
    app.close()
    found = {name.split("tasks.approve.")[-1]: v for name, v in readings.items()}
    # One wait: 100 seconds before the run and 15 in it
    assert found["wait_mean"] == pytest.approx(115)
    assert found["service_mean"] == pytest.approx(60)


@pytest.mark.parametrize(
    "entities, message",
    [
        ([{"key": "a", "task": "nowhere"}], "no task 'nowhere'"),
        (
            [{"key": "a", "task": "approve"}, {"key": "a", "task": "approve"}],
            "'a' of the start state is given twice",
        ),
        (
            [{"key": k, "task": "approve", "in_service": 1} for k in "ab"],
            "2 entities in service at 'clerks', which has 1 units",
        ),
        (
            [{"key": "a", "task": "approve", "in_service": 1, "waiting": 1}],
            "takes one of waiting, in_service and branches",
        ),
        ([{"key": "a", "task": "approve", "unit": "ana"}], "needs in_service"),
        (
            [{"key": "a", "task": "approve", "unit": "ana", "in_service": 1}],
            "has no unit 'ana'",
        ),
        (
            [{"key": "a", "task": "approve", "branches": {"x": "done"}}],
            "waits for no child flow",
        ),
        ([{"key": "a", "task": "approve", "arrival": "x"}], "no arrival is called 'x'"),
        ([{"key": "", "task": "approve"}], "needs a key"),
    ],
)
def test_a_state_that_does_not_fit_is_refused(tmp_path, entities, message):
    with pytest.raises(ValueError, match=message):
        run(tmp_path, shop(entities))


@pytest.mark.parametrize(
    "branches, message",
    [
        ("{stock: done}", "needs the place of each of its branches"),
        ("{stock: done, credit: done, boxes: done}", "'boxes' takes a list"),
        ("{stock: [done], credit: done, boxes: [done, done]}", "'stock' takes one"),
    ],
)
def test_branches_that_do_not_fit_are_refused(tmp_path, branches, message):
    head, rest = BRANCHES.split("      branches:\n")
    tail = rest[rest.index("    - {key: order-2") :]
    text = f"{head}      branches: {branches}\n{tail}"
    with pytest.raises(ValueError, match=message):
        run(tmp_path, text)


DECIDE = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
arrivals:
  orders: {gap: 1000 h, spawn: review}
decisions:
  reviewer: {type: log, path: answers.jsonl}
start_state:
  entities:
    - {key: a, task: review, in_service: 45, attributes: {verdict: accept}}
tasks:
  review:
    service_time: 60
    decide: {from: reviewer, into: verdict, default: reject}
    payload: {verdict: {gen: attr, name: verdict}}
run: {until: 100}
"""


def test_work_in_service_is_not_decided_again(tmp_path):
    # A log holds a decision or more; this one is of an entity that never comes
    other = {"status": "decided", "key": "b", "task": "review", "visit": 1}
    other |= {"request": 1, "asked_at": 0, "answered_at": 0, "answer": "x"}
    (tmp_path / "answers.jsonl").write_text(json.dumps({"value": other}))
    records = run(tmp_path, DECIDE)
    assert events(records) == [(15, "a")]
    assert events(records, "decided") == []
    values = [each["value"] for each in records if "verdict" in each["value"]]
    assert values == [{"verdict": "accept"}]
    with pytest.raises(ValueError, match="needs the attribute 'verdict'"):
        run(tmp_path, DECIDE.replace(", attributes: {verdict: accept}", ""))


def test_a_trace_holds_the_work_that_was_in_service(tmp_path):
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_start_state([{"key": "a", "task": "approve", "in_service": 45}])
    app.add_arrival("orders", gap=100_000, spawn="approve")

    @app.task(service_time=60)
    def approve(task_id):
        return None

    seen = []

    class Traced:
        takes_visits = True

        async def run(self, egress_queue):
            import asyncio
            import queue

            while True:
                try:
                    seen.extend(egress_queue.get_nowait())
                except queue.Empty:
                    await asyncio.sleep(0.005)

    app.add_egress(Traced())
    app.run(until=100)
    work = next(each for each in seen if each.get("task") == "approve")
    assert [name for name, *_ in work["value"]["phases"]] == ["service"]


def test_a_line_of_the_file_is_named_when_it_is_wrong(tmp_path):
    (tmp_path / "open.jsonl").write_text(
        '{"key": "a", "task": "approve"}\n{"key": "b", "job": "approve"}\n'
    )
    text = shop([]).replace("  entities:\n", "  entities: open.jsonl")
    with pytest.raises(ValueError, match="open.jsonl:2"):
        run(tmp_path, text)


def test_a_draining_run_ends_when_the_open_entities_have_left(tmp_path):
    entities = [{"key": "a", "task": "approve", "in_service": 45}]
    text = shop(entities).replace("run: {until: 10 h}", "run: {until: 1, drain: true}")
    records = run(tmp_path, text)
    assert events(records) == [(15, "a")]
