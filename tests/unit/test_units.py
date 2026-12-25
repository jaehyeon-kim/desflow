"""Resources whose units have names, each with a speed and a duty of its own."""

import pytest

from desflow import (
    CapacityConfig,
    DynamicRealtimeEnvironment,
    DynamicResource,
    Unit,
    SimulationContext,
    UnitResource,
)
from desflow.values import Template
from tests.conformance.harness import run_builder, run_yaml_text

WORKERS = {"ana": Unit(speed=2), "ben": Unit(), "cy": Unit(speed=0.5)}


def build(units, **kwargs):
    env = DynamicRealtimeEnvironment(factor=0)
    return env, UnitResource(env, "S", "clerks", units=units, **kwargs)


def serve(env, clerks, name, work, log, at=0, priority=0):
    yield env.timeout(at)
    with clerks.request(priority=priority) as request:
        yield request
        log.append((env.now, name, request.unit.name))
        yield env.timeout(work / request.unit.speed)
        log.append((env.now, name, "end"))


def test_a_unit_serves_at_its_speed_and_the_longest_idle_is_next():
    env, clerks = build(WORKERS)
    log = []
    for number, name in enumerate("abcd"):
        env.process(serve(env, clerks, name, 10, log, at=number * 0.1))
    env.run(until=100)
    starts = {name: (at, unit) for at, name, unit in log if unit != "end"}
    # Ana is free first, so she takes the fourth
    assert starts["d"] == (5, "ana")
    assert {name: unit for name, (_, unit) in starts.items()} == {
        "a": "ana",
        "b": "ben",
        "c": "cy",
        "d": "ana",
    }
    ends = {name: at for at, name, unit in log if unit == "end"}
    assert ends == pytest.approx({"a": 5, "b": 10.1, "c": 20.2, "d": 10})


@pytest.mark.parametrize(
    "choose, second", [("longest_idle", "ben"), ("in_order", "ana")]
)
def test_choose_says_which_free_unit_is_next(choose, second):
    env, clerks = build({"ana": Unit(), "ben": Unit()}, choose=choose)
    log = []
    env.process(serve(env, clerks, "a", 1, log))
    env.process(serve(env, clerks, "b", 1, log, at=5))
    env.run(until=20)
    assert [unit for _, _, unit in log if unit != "end"] == ["ana", second]


def test_a_unit_off_duty_ends_its_work_and_another_can_start_beside_it():
    env, clerks = build({"ana": Unit(), "ben": Unit(on_duty=False)})
    log = []
    env.process(serve(env, clerks, "a", 10, log))
    env.process(serve(env, clerks, "b", 10, log, at=1))
    env.process(serve(env, clerks, "c", 10, log, at=2))

    def change():
        yield env.timeout(5)
        env.registry.update("S.resources.clerks.units.ana.on_duty", False)
        env.registry.update("S.resources.clerks.units.ben.on_duty", True)
        yield env.timeout(1)
        assert (clerks.capacity, clerks.in_use, clerks._owed) == (1, 2, 1)

    env.process(change())
    env.run(until=100)
    assert log == [
        (0, "a", "ana"),
        (5, "b", "ben"),
        (10, "a", "end"),
        (15, "b", "end"),
        (15, "c", "ben"),
        (25, "c", "end"),
    ]


def test_a_preempting_request_takes_a_unit_that_is_on_duty():
    import simpy

    env, clerks = build({"ana": Unit(), "ben": Unit()}, queue="priority", preempt=True)
    lost = []

    def holds(priority):
        with clerks.request(priority=priority) as request:
            yield request
            try:
                yield env.timeout(100)
            except simpy.Interrupt:
                lost.append((env.now, request.unit.name))

    def urgent():
        yield env.timeout(1)
        env.registry.update("S.resources.clerks.units.ben.on_duty", False)
        with clerks.request(priority=0) as request:
            yield request
            lost.append((env.now, "taken", request.unit.name))

    env.process(holds(1))
    env.process(holds(2))
    env.process(urgent())
    env.run(until=50)
    # Ben has the lower rank, and is off duty, so ana is taken
    assert lost == [(1, "ana"), (1, "taken", "ana")]


def test_a_breakdown_stops_every_unit():
    env, clerks = build({"ana": Unit(), "ben": Unit()})
    log = []

    def stop():
        yield env.timeout(1)
        clerks.fail(interrupt_work=False)
        assert clerks.capacity == 0
        yield env.timeout(9)
        clerks.repair()

    env.process(stop())
    env.process(serve(env, clerks, "a", 1, log, at=2))
    env.run(until=50)
    assert log == [(10, "a", "ana"), (11, "a", "end")]


@pytest.mark.parametrize("choose", ["longest_idle", "in_order"])
@pytest.mark.parametrize("queue", ["fifo", "lifo", "priority"])
def test_equal_units_give_the_times_of_a_plain_resource(choose, queue):
    import random

    def run(named):
        env = DynamicRealtimeEnvironment(factor=0)
        if named:
            units = {name: Unit() for name in "abc"}
            clerks = UnitResource(
                env, "S", "clerks", units=units, choose=choose, queue=queue
            )
        else:
            env.registry.register_resource("S", "clerks", CapacityConfig(3, 3))
            clerks = DynamicResource(env, "S", "clerks", queue=queue)
        rng, times = random.Random(3), []

        def job(number, at, work, priority):
            yield env.timeout(at)
            with clerks.request(priority=priority) as request:
                yield request
                times.append((env.now, number))
                yield env.timeout(work)

        for number in range(300):
            env.process(
                job(
                    number,
                    rng.uniform(0, 100),
                    rng.expovariate(1),
                    rng.randrange(3),
                )
            )
        env.run(until=1000)
        return times

    assert run(True) == run(False)


def test_the_paths_of_a_unit_refuse_what_they_cannot_hold():
    env, clerks = build(WORKERS)
    change = env.registry.change
    speed = "S.resources.clerks.units.ben.speed"
    assert change(speed, 1.2).new == 1.2 and clerks.units["ben"].speed == 1.2
    assert change(speed, "3").new == 3.0
    for wrong in (0, -1, float("nan"), float("inf"), True, "fast", None):
        with pytest.raises(ValueError, match="a number above 0"):
            change(speed, wrong)
    with pytest.raises(ValueError, match="on_duty' of a unit"):
        change("S.resources.clerks.current_cap", 1)
    assert env.registry.get("S.resources.clerks.current_cap").value == 3


@pytest.mark.parametrize(
    "units, choose, message",
    [
        ({}, "in_order", "one unit or more"),
        ({"a.b": Unit()}, "in_order", "without a dot"),
        ({"a": Unit()}, "best", "choose must be one of"),
        ({"a": {"speed": 0}}, "in_order", "unit 'a': speed must be a number above 0"),
        ({"a": {"on_duty": 1}}, "in_order", "on_duty must be true or false"),
        ({"a": {"pace": 1}}, "in_order", "takes speed, on_duty and skills"),
        ({"a": 3}, "in_order", "takes speed, on_duty and skills"),
    ],
)
def test_wrong_units_are_refused(units, choose, message):
    with pytest.raises(ValueError, match=message):
        build(units, choose=choose)


# ------------------------------------------------- the builder and a blueprint

SHOP = """
simulation: {sim_id: S, factor: 0, random_seed: 7}
run: {until: 100}
resources:
  clerks: {units: {ana: {speed: 2}, ben: {}, cy: {speed: 0.5, on_duty: false}}}
arrivals:
  orders: {spawn: pack, gap: 1, max_events: 3, first_at: 0}
tasks:
  pack:
    resource: clerks
    service_time: 10
    payload: {by: {gen: expr, expr: unit.name}, speed: {gen: expr, expr: unit.speed}}
    next: {when: [{condition: unit.speed > 1, task: check}]}
  check: {service_time: 1, payload: {ok: true}}
"""


def play(tmp_path, text):
    outcome = run_yaml_text(tmp_path, text, {})
    assert outcome.error is None, repr(outcome.error)
    return outcome.records


def served(records, field="by"):
    return [
        (round(row["sim_ts"], 6), row["value"][field])
        for row in records
        if row["stream_type"] == "event" and field in row["value"]
    ]


def last_of(records, name):
    return [
        row["value"]
        for row in records
        if row["stream_type"] == "telemetry" and row["path_id"] == name
    ][-1]


def test_a_task_is_served_at_the_speed_of_its_unit(tmp_path):
    records = play(tmp_path, SHOP)
    assert served(records) == [(5, "ana"), (10, "ana"), (11, "ben")]
    # `next` still reads the unit after it was given back
    assert len(served(records, "ok")) == 2


def test_the_builder_gives_the_records_of_the_blueprint(tmp_path):
    app = SimulationContext("S", factor=0, random_seed=7)
    app.add_resource(
        "clerks",
        units={"ana": Unit(speed=2), "ben": {}, "cy": Unit(speed=0.5, on_duty=False)},
    )
    app.add_arrival("orders", gap=1, spawn="pack", max_events=3, first_at=0)
    who = {
        "by": {"gen": "expr", "expr": "unit.name"},
        "speed": {"gen": "expr", "expr": "unit.speed"},
    }

    @app.task(
        resource_id="clerks",
        service_time=10,
        next={"when": [{"condition": "unit.speed > 1", "task": "check"}]},
    )
    def pack(task_id):
        return Template(who)

    @app.task(service_time=1)
    def check(task_id):
        return {"ok": True}

    assert served(run_builder(app, 100)) == served(play(tmp_path, SHOP))


def test_a_run_leaves_the_declared_units_as_they_were(tmp_path):
    text = (
        SHOP
        + "scenario: [{at: 2, path: S.resources.clerks.units.ben.speed, value: 4}]\n"
    )
    (tmp_path / "model.yaml").write_text(text)
    app = SimulationContext.from_yaml(tmp_path / "model.yaml")
    app.run(until=50)
    assert app._holders.resources_config["clerks"].units["ben"] == Unit()


def test_a_change_of_speed_counts_from_the_next_service(tmp_path):
    text = (
        SHOP
        + "scenario: [{at: 2, path: S.resources.clerks.units.ben.speed, value: 4}]\n"
    )
    text = text.replace("max_events: 3", "max_events: 4").replace("{speed: 2}", "{}")
    # ana 0 to 10, ben 1 to 11 at the speed it started with, ana 10 to 20, ben 11 to 13.5
    assert served(play(tmp_path, text)) == [
        (10, "ana"),
        (11, "ben"),
        (13.5, "ben"),
        (20, "ana"),
    ]


def test_an_interrupted_task_keeps_the_work_that_is_left(tmp_path):
    text = """
simulation: {sim_id: S, factor: 0}
run: {until: 100}
resources:
  clerks: {units: {ana: {speed: 2}, ben: {on_duty: false}}, queue: priority, preempt: true}
arrivals:
  slow: {spawn: slow, initial: 1}
  fast: {spawn: fast, gap: 1, max_events: 1}
tasks:
  slow:
    resource: clerks
    priority: 5
    service_time: 20
    payload: {by: {gen: expr, expr: unit.name}}
  fast: {resource: clerks, priority: 0, service_time: 20, payload: {fast: true}}
scenario: [{at: 2, path: S.resources.clerks.units.ben.on_duty, value: true}]
"""
    # 2 of the 20 are done in the first second at speed 2; ben does the other 18 from 2
    assert served(play(tmp_path, text)) == [(20, "ben")]


def test_every_member_of_a_batch_reads_the_unit_that_served_it(tmp_path):
    text = SHOP.replace(
        "service_time: 10\n", "service_time: 10\n    batch: {size: 3}\n"
    )
    assert served(play(tmp_path, text)) == [(7, "ana")] * 3


def test_the_slowest_unit_sets_the_time_of_a_task_with_two_resources(tmp_path):
    text = SHOP.replace(
        "resources:\n", "resources:\n  desks: {units: {left: {speed: 0.2}}}\n"
    ).replace("resource: clerks", "resource: [desks, clerks]")
    assert served(play(tmp_path, text)) == [(50, "left")]


@pytest.mark.parametrize(
    "form",
    [
        "{wait: {request: clerks}, service_time: 10, PAYLOAD}",
        "{seize: clerks, service_time: 10, release: clerks, PAYLOAD}",
    ],
)
def test_a_unit_from_a_wait_or_a_seize_serves_too(tmp_path, form):
    head, _, _ = SHOP.partition("tasks:")
    payload = "payload: {by: {gen: expr, expr: unit.name}}"
    text = head + "tasks:\n  pack: " + form.replace("PAYLOAD", payload) + "\n"
    assert served(play(tmp_path, text)) == [(5, "ana"), (10, "ana"), (11, "ben")]


def test_the_statistics_of_each_unit(tmp_path):
    text = SHOP + "stats: {level: basic, interval: 50}\n"
    records = play(tmp_path, text)
    read = lambda name: last_of(records, f"S.stats.units.clerks.{name}")  # noqa: E731
    assert [read(f"{unit}.finished") for unit in ("ana", "ben", "cy")] == [2, 1, 0]
    assert read("ana.utilization_avg") == pytest.approx(10)
    assert read("cy.utilization_avg") == 0
    assert read("cy.capacity") == 0
    assert last_of(records, "S.stats.resources.clerks.capacity") == 2


def test_a_unit_that_works_off_duty_is_never_above_100_percent():
    env, clerks = build({"ana": Unit()})
    env.sim_id = "S"
    env.stats.configure("S", "basic", 1)
    env.process(serve(env, clerks, "a", 20, []))

    def leave():
        yield env.timeout(10)
        env.registry.update("S.resources.clerks.units.ana.on_duty", False)

    env.process(leave())
    env.run(until=40)
    assert env.stats.readings()["S.stats.units.clerks.ana.utilization_avg"] == 100


@pytest.mark.parametrize(
    "change, message",
    [
        (("units:", "current_cap: 3, units:"), "units and current_cap cannot be set"),
        (("units:", "family: true, units:"), "units and family cannot be set"),
        (("{speed: 2}", "{speed: 0}"), "unit 'ana': speed must be a number above 0"),
        (("{speed: 2}", "{pace: 2}"), "pace"),
        (("unit.speed > 1", "unit.pace > 1"), "write unit.name or unit.speed"),
        (
            ("units: {ana: {speed: 2}, ben: {}, cy: {speed: 0.5, on_duty: false}}", ""),
            "no resource has units",
        ),
        (("units: {", "choose: best, units: {"), "longest_idle"),
    ],
)
def test_a_wrong_blueprint_is_refused_at_its_line(tmp_path, change, message):
    path = tmp_path / "model.yaml"
    assert change[0] in SHOP
    path.write_text(SHOP.replace(*change))
    with pytest.raises(ValueError, match=message) as caught:
        SimulationContext.from_yaml(path)
    assert "model.yaml:" in str(caught.value)


def test_a_unit_read_before_the_task_holds_one_ends_the_run(tmp_path):
    text = SHOP.replace(
        "resource: clerks", "resource: clerks\n    patience: unit.speed + 1"
    )
    outcome = run_yaml_text(tmp_path, text, {})
    assert "no named unit serves the task" in repr(outcome.error)


def test_choose_needs_units():
    app = SimulationContext("S", factor=0)
    with pytest.raises(ValueError, match="choose picks among named units"):
        app.add_resource("clerks", 2, choose="in_order")
    with pytest.raises(ValueError, match="resource 'clerks': units and max_cap"):
        app.add_resource("clerks", max_cap=2, units={"ana": Unit()})


@pytest.mark.parametrize("speed", [2, 0.5])
def test_the_mean_service_is_divided_by_the_speed(tmp_path, speed):
    text = f"""
simulation: {{sim_id: S, factor: 0, random_seed: 7}}
run: {{until: 400000}}
resources: {{clerks: {{units: {{ana: {{speed: {speed}}}}}}}}}
arrivals: {{orders: {{spawn: pack, gap: 200, max_events: 2000, first_at: 0}}}}
services: {{pack: {{dist: gamma, shape: 4, scale: 2.5}}}}
tasks:
  pack:
    resource: clerks
    service: pack
    payload: {{by: {{gen: expr, expr: unit.name}}}}
"""
    times = [at % 200 for at, _ in served(play(tmp_path, text))]
    assert len(times) == 2000
    error = 5 / speed / len(times) ** 0.5
    assert abs(sum(times) / len(times) - 10 / speed) < 3 * error


def test_equal_units_give_the_records_of_a_plain_resource(tmp_path):
    model = """
simulation: {sim_id: S, factor: 0, random_seed: 7, logical_start_time: "2026-01-01T00:00:00"}
run: {until: 2000}
resources: {clerks: %s}
arrivals: {orders: {spawn: pack, dist: exponential, mean: 4}}
services: {pack: {dist: exponential, mean: 10}}
tasks:
  pack: {resource: clerks, service: pack, payload: {ok: true}}
"""
    named, plain = (
        [row for row in play(tmp_path, model % form) if row["stream_type"] == "event"]
        for form in ("{units: {a: {}, b: {}, c: {}}}", "{current_cap: 3}")
    )
    assert named == plain and len(named) > 1000
