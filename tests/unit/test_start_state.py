"""A run that starts with entities in the model: waiting, in service, or in the branches
of a task that waits for child flows."""

import json
import statistics

import pytest

from desflow import SimulationContext
from desflow.values import generator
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


def test_an_entity_that_names_no_unit_leaves_the_named_one(tmp_path):
    units = "{units: {ana: {speed: 2}, ben: {speed: 1}}}"
    entities = [
        {"key": "x", "task": "approve", "in_service": 10},
        {"key": "y", "task": "approve", "in_service": 10, "unit": "ana"},
    ]
    found = events(run(tmp_path, shop(entities, resource=units)))
    assert found == [(20, "y"), (50, "x")]


def test_patience_is_drawn_from_what_is_longer_than_the_wait(tmp_path):
    entities = [{"key": f"o{n}", "task": "approve", "waiting": 100} for n in range(500)]
    text = shop(entities, resource="{current_cap: 0, max_cap: 1}").replace(
        "    service: approve\n",
        "    service: approve\n    patience: {gen: uniform, low: 0, high: 200}\n",
    )
    left = [end for end, _ in events(run(tmp_path, text), "reneged")]
    assert len(left) == 500 and 0 < min(left) and max(left) < 100
    assert statistics.fmean(left) == pytest.approx(50, abs=5)


def test_a_patience_that_is_over_ends_at_once(tmp_path, caplog):
    entities = [
        {"key": "busy", "task": "approve", "in_service": 1},
        {"key": "a", "task": "approve", "waiting": 500},
    ]
    text = shop(entities).replace(
        "    service: approve\n", "    service: approve\n    patience: 100\n"
    )
    assert events(run(tmp_path, text), "reneged") == [(0, "a")]
    assert "none of 1000 draws of its patience was as long" in caplog.text


@pytest.mark.parametrize(
    "batch, start",
    [
        ("{size: 5, timeout: 100}", 10),
        ("{size: 5, close_when: batch.age >= 90}", 0),
        ("{size: 5, timeout: 50}", 0),
    ],
)
def test_a_batch_counts_the_wait_of_its_first_member(tmp_path, batch, start):
    entities = [
        {"key": "a", "task": "approve", "waiting": 20},
        {"key": "b", "task": "approve", "waiting": 90},
    ]
    text = shop(entities).replace(
        "    service: approve\n", f"    service: approve\n    batch: {batch}\n"
    )
    assert events(run(tmp_path, text), "started")[0] == (start, "b")


def test_no_arrival_takes_a_key_of_the_start_state(tmp_path):
    text = shop(
        [
            {"key": "orders-1", "task": "approve"},
            {"key": "orders-3", "task": "approve"},
        ]
    ).replace("gap: 1000 h", "gap: 1000, max_events: 3")
    keys = [key for _, key in events(run(tmp_path, text))]
    assert keys == ["orders-1", "orders-3", "orders-2", "orders-4", "orders-5"]


def test_keys_that_come_again_do_not_keep_an_arrival_waiting():
    app = SimulationContext(sim_id="Shop", factor=0, random_seed=1)
    app.add_start_state([{"key": f"k{n}", "task": "approve"} for n in range(2)])
    app.add_arrival("orders", gap=100, spawn="approve", key=lambda n: f"k{n % 2}")

    starts = []

    @app.task(service_time=60)
    def approve(task_id):
        starts.append(app.env.now)
        return None

    app.run(until=250)
    assert starts == [0, 0, 100, 200]


SHARED = """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
arrivals:
  orders: {gap: 1000 h, spawn: top}
start_state:
  entities:
    - key: a
      task: top
      branches: {m: {task: mid, branches: {l: {task: low, in_service: 5}}}}
tasks:
  top: {payload: null, wait: {all: {m: {task: mid, share_args: true}}}, next: end}
  mid: {payload: null, wait: {all: {l: {task: low, share_args: true}}}}
  low: {service_time: 10, payload: null, set_args: {w: 7}}
  end: {payload: {w: {gen: expr, expr: arg.w}}}
run: {until: 100}
"""


def test_child_flows_share_the_arguments_that_nobody_has_set_yet(tmp_path):
    records = run(tmp_path, SHARED)
    assert [each["value"] for each in records if "w" in each["value"]] == [{"w": 7}]
    text = SHARED.replace("task: low, in_service: 5", "task: low, args: {w: 1}")
    with pytest.raises(ValueError, match="'l' has share_args, so its args are those"):
        run(tmp_path, text)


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
    readings = app.env.stats.readings()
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
        ([{"key": True, "task": "approve"}], "a key is a text or a whole number"),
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


def test_a_line_can_hold_the_line_separator_of_unicode(tmp_path):
    line = {"key": "a", "task": "approve", "attributes": {"tier": "x\u2028y"}}
    (tmp_path / "open.jsonl").write_text(
        json.dumps(line, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    text = shop([]).replace("  entities:\n", "  entities: open.jsonl")
    assert events(run(tmp_path, text)) == [(60, "a")]


@pytest.mark.parametrize(
    "task, resource, message",
    [
        ("wait: {timeout: 50}", "{current_cap: 1}", "waits for a timeout before its"),
        ("release: clerks", "{current_cap: 1}", "has release"),
        ("", "{current_cap: 0, max_cap: 1, queue_limit: 1}", "whose queue_limit is 1"),
    ],
)
def test_a_wait_that_does_not_fit_is_refused(tmp_path, task, resource, message):
    entities = [{"key": k, "task": "approve", "waiting": 5} for k in "ab"]
    text = shop(entities, resource=resource).replace(
        "    service: approve\n", f"    service: approve\n    {task}\n"
    )
    with pytest.raises(ValueError, match=message):
        run(tmp_path, text)


@pytest.mark.parametrize("key", ["0", "attr.amount"])
def test_no_service_goes_on_at_a_member_that_the_run_chooses(tmp_path, key):
    text = shop(
        [{"key": "a", "task": "approve", "in_service": 5}],
        resource="{family: true, members: 9}",
    ).replace("resource: clerks", f"resource: {{of: clerks, key: {key}}}")
    with pytest.raises(ValueError, match="a member of a family that is chosen"):
        run(tmp_path, text)
    assert events(run(tmp_path, text.replace("in_service", "waiting"))) == [(60, "a")]


def test_a_draining_run_ends_when_the_open_entities_have_left(tmp_path):
    entities = [{"key": "a", "task": "approve", "in_service": 45}]
    text = shop(entities).replace("run: {until: 10 h}", "run: {until: 1, drain: true}")
    records = run(tmp_path, text)
    assert events(records) == [(15, "a")]


def test_the_wait_before_the_run_counts_once_for_a_batch(tmp_path):
    """b joins the batch of a, is interrupted, and opens the next one from then on."""
    entities = [
        {"key": key, "task": "approve", "waiting": waited, "attributes": {"left": left}}
        for key, waited, left in (("a", 100, 105), ("b", 90, 1000))
    ]
    text = shop(entities).replace(
        "    service: approve\n",
        "    service: approve\n    batch: {size: 5, timeout: 120}\n"
        "    patience: attr.left\n    on_interrupt: resume\n",
    )
    steps = "scenario:\n  - {at: 10, interrupt: {task: approve}}\nrun:"
    records = run(tmp_path, text.replace("run:", steps))
    assert events(records, "started") == [(130, "b")]


@pytest.mark.parametrize(
    "entity, message",
    [
        ({"attributes": []}, "attributes is a mapping"),
        ({"attributes": 0}, "attributes is a mapping"),
        ({"in_service": 0, "unit": ["u1"]}, "unit is the name of a unit"),
        ({"branches": {"pick": [[{"task": "child"}]]}}, "element 0 needs a task"),
    ],
)
def test_a_malformed_entity_is_refused(entity, message):
    app = SimulationContext(sim_id="Shop", factor=0)
    with pytest.raises(ValueError, match=message):
        app.add_start_state([{"key": "a", "task": "pack", **entity}])


def test_a_service_time_that_reads_a_var_is_drawn_until_it_is_long_enough():
    ends = []
    for seed in range(20):
        app = SimulationContext(sim_id="Shop", factor=0, random_seed=seed)
        app.add_resource("clerks", current_cap=1, max_cap=1)
        app.add_arrival("orders", gap=float("inf"), spawn="approve")

        @app.task(
            resource_id="clerks",
            vars={"work": generator({"gen": "uniform", "low": 0, "high": 20})},
            service_time=generator({"gen": "var", "name": "work"}),
        )
        def approve(task_id):
            return {"event_type": "approved"}

        app.add_start_state([{"key": "a", "task": "approve", "in_service": 15}])
        app.run()
        ends.append(app.env.now)
    # What is left of a service time between 15 and 20
    assert len(ends) == 20
    assert all(0 < end < 5 for end in ends)


def test_a_lookup_can_read_a_task_that_only_the_start_state_begins(tmp_path):
    records = run(
        tmp_path,
        """
simulation: {sim_id: Shop, factor: 0, random_seed: 1}
arrivals: {orders: {gap: 10, max_events: 1, spawn: pack}}
start_state: {entities: [{key: a, task: stock}]}
tasks:
  stock: {payload: {shelf: 7}}
  pack: {payload: {shelf: {gen: lookup, task: stock, path: shelf}}}
run: {until: 20}
""",
    )
    [packed] = [r["value"] for r in records if r.get("task") == "pack"]
    assert packed == {"shelf": 7}
