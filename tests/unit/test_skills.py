"""Units with skills: who serves whom, the order of the queue, and the three APIs."""

import math
import random

import pytest
import simpy

from desflow import (
    DynamicRealtimeEnvironment,
    InMemoryEgress,
    SimulationContext,
    Unit,
    UnitResource,
)
from desflow.resources.resource import QueueFull
from desflow.values import Template
from desflow.values.models import Sequence
from tests.conformance.harness import run_builder, run_yaml_text


class Kept(InMemoryEgress):
    """Keeps the records as they were published."""

    def __init__(self):
        super().__init__()
        self.records = []

    def _keep(self, batch):
        self.records += [dict(each) for each in batch]


PHONES = {"ana": Unit(skills=["phone", "laptop"]), "ben": Unit(skills=["phone"])}


def build(units, **kwargs):
    env = DynamicRealtimeEnvironment(factor=0)
    return env, UnitResource(env, "S", "techs", units=units, **kwargs)


def serve(env, techs, name, skill, log, at=0, work=10, priority=0):
    yield env.timeout(at)
    with techs.request(priority=priority, skill=skill) as request:
        yield request
        log.append((env.now, name, request.unit.name))
        yield env.timeout(work)


def test_only_a_unit_with_the_skill_serves_and_the_line_behind_goes_on():
    env, techs = build(PHONES)
    log = []
    for number, (name, skill) in enumerate(
        [("a", "laptop"), ("b", "laptop"), ("c", "phone"), ("d", "phone")]
    ):
        env.process(serve(env, techs, name, skill, log, at=number))
    env.run(until=100)
    # Ben cannot take b, so he takes c, which came later. Ana is free at 10 and takes b
    assert log == [(0, "a", "ana"), (2, "c", "ben"), (10, "b", "ana"), (12, "d", "ben")]


def test_a_unit_without_skills_and_a_request_without_one_fit_everything():
    env, techs = build({"ana": Unit(skills=["phone"]), "all": Unit()})
    log = []
    env.process(serve(env, techs, "a", "laptop", log))
    env.process(serve(env, techs, "b", None, log))
    env.process(serve(env, techs, "c", "roof", log))
    env.run(until=100)
    assert log == [(0, "a", "all"), (0, "b", "ana"), (10, "c", "all")]


def test_an_unknown_skill_and_a_resource_without_units_are_refused():
    env, techs = build(PHONES)
    with pytest.raises(ValueError, match="no unit has the skill 'roof'; .*laptop, ph"):
        techs.request(skill="roof")
    with pytest.raises(ValueError, match="a skill is a text, got 3"):
        techs.request(skill=3)
    assert len(techs.queue) == 0
    app = SimulationContext("S", factor=0)
    app.add_resource("desk", 1)
    app.start()
    with pytest.raises(ValueError, match="no named units"):
        app.get_resource("desk").request(skill="phone")
    app.close()


def test_the_skill_of_a_unit_off_duty_counts():
    env, techs = build(
        {"ana": Unit(skills=["laptop"], on_duty=False), "ben": Unit(skills=["phone"])}
    )
    log = []
    env.process(serve(env, techs, "a", "laptop", log))

    def begin():
        yield env.timeout(7)
        env.registry.update("S.resources.techs.units.ana.on_duty", True)

    env.process(begin())
    env.run(until=50)
    assert log == [(7, "a", "ana")]


@pytest.mark.parametrize(
    "choose, unit",
    [
        ("longest_idle", "slow"),
        ("in_order", "slow"),
        ("fastest", "quick"),
        ("fewest_skills", "narrow"),
    ],
)
def test_choose_ranks_the_free_units(choose, unit):
    env, techs = build(
        {
            "slow": Unit(skills=["a", "b"]),
            "quick": Unit(speed=2),
            "narrow": Unit(speed=1.5, skills=["a"]),
        },
        choose=choose,
    )
    log = []
    env.process(serve(env, techs, "x", "a", log))
    env.run(until=5)
    assert log == [(0, "x", unit)]


def test_least_busy_counts_the_share_of_the_time_on_duty():
    env, techs = build({"ana": Unit(), "ben": Unit(on_duty=False)}, choose="least_busy")
    log = []
    # Ana works 30 of 100 seconds. Ben comes at 80 and works 15 of 20, which is a
    # larger share of less time
    env.process(serve(env, techs, "a", None, log, work=30))

    def begin():
        yield env.timeout(80)
        env.registry.update("S.resources.techs.units.ben.on_duty", True)

    env.process(begin())
    env.process(serve(env, techs, "b", None, log, at=81, work=15))
    env.process(serve(env, techs, "c", None, log, at=100, work=1))
    env.run(until=120)
    assert log == [(0, "a", "ana"), (81, "b", "ben"), (100, "c", "ana")]
    assert techs.units["ana"].busy_share == pytest.approx(31 / 120)
    assert techs.units["ben"].busy_share == pytest.approx(15 / 40)


def test_work_finished_off_duty_never_makes_a_share_above_1():
    env, techs = build({"ana": Unit()})
    env.process(serve(env, techs, "a", None, [], work=20))

    def leave():
        yield env.timeout(10)
        env.registry.update("S.resources.techs.units.ana.on_duty", False)

    env.process(leave())
    env.run(until=50)
    assert techs.units["ana"].busy_share == 1


def test_a_preemption_takes_a_unit_with_the_skill():
    env, techs = build(PHONES, queue="priority", preempt=True)
    lost = []

    def holds(priority, skill):
        with techs.request(priority=priority, skill=skill) as request:
            yield request
            try:
                yield env.timeout(100)
            except simpy.Interrupt:
                lost.append((env.now, request.unit.name))

    def urgent():
        yield env.timeout(1)
        with techs.request(priority=0, skill="laptop") as request:
            yield request
            lost.append((env.now, "taken", request.unit.name))

    env.process(holds(1, "laptop"))
    env.process(holds(5, "phone"))
    env.process(urgent())
    env.run(until=50)
    # Ben's work has the lower rank, and he cannot repair a laptop
    assert lost == [(1, "ana"), (1, "taken", "ana")]


@pytest.mark.parametrize("queue", ["fifo", "lifo", "priority"])
@pytest.mark.parametrize("choose", ["longest_idle", "fastest", "least_busy"])
def test_equal_skills_give_the_times_of_units_without_them(choose, queue):
    def run(skills, skill):
        units = {name: Unit(skills=skills) for name in "abc"}
        env, techs = build(units, choose=choose, queue=queue)
        rng, log = random.Random(3), []
        for number in range(300):
            env.process(
                serve(
                    env,
                    techs,
                    number,
                    skill,
                    log,
                    at=rng.uniform(0, 100),
                    work=rng.expovariate(1),
                    priority=rng.randrange(3),
                )
            )
        env.run(until=1000)
        return log

    assert run(["phone"], "phone") == run(None, None)


def test_two_skills_are_two_queues():
    """With a unit of its own for each skill, each line is an M/M/1 queue, whose mean
    wait is rho / (mu - lambda), however the arrivals of the two mix in one line."""
    env, techs = build({"a": Unit(skills=["x"]), "b": Unit(skills=["y"])})
    rng, waits = random.Random(11), {"x": [], "y": []}
    rates = {"x": 0.5, "y": 0.8}

    def job(skill):
        came = env.now
        with techs.request(skill=skill) as request:
            yield request
            waits[skill].append(env.now - came)
            yield env.timeout(rng.expovariate(1))

    def source(skill):
        while True:
            yield env.timeout(rng.expovariate(rates[skill]))
            env.process(job(skill))

    for skill in rates:
        env.process(source(skill))
    env.run(until=100_000)
    for skill, rate in rates.items():
        batches = [
            sum(waits[skill][at : at + 2000]) / 2000
            for at in range(0, len(waits[skill]) - 1999, 2000)
        ]
        mean = sum(batches) / len(batches)
        spread = sum((each - mean) ** 2 for each in batches) / (len(batches) - 1)
        assert abs(mean - rate / (1 - rate)) < 3 * math.sqrt(spread / len(batches))


@pytest.mark.parametrize("skills", ["phone", [], [""], [1], {"phone": True}], ids=repr)
def test_wrong_skills_are_refused(skills):
    with pytest.raises(ValueError, match="skills is a list of one name or more"):
        Unit(skills=skills)


# ------------------------------------------------- the builder and a blueprint

SHOP = """
simulation: {sim_id: S, factor: 0, random_seed: 7}
run: {until: 100}
resources:
  techs: {units: {ana: {skills: [phone, laptop]}, ben: {skills: [phone]}}}
arrivals:
  orders:
    spawn: repair
    gap: 1
    max_events: 4
    first_at: 0
    attributes: {device: {gen: sequence, start: 0}}
tasks:
  repair:
    resource: techs
    skill: "'laptop' if attr.device < 2 else 'phone'"
    service_time: 10
    payload: {by: {gen: expr, expr: unit.name}}
"""


def served(outcome):
    assert outcome.error is None, repr(outcome.error)
    return [
        (row["sim_ts"], row["value"]["by"])
        for row in outcome.records
        if row["stream_type"] == "event" and "by" in row["value"]
    ]


def play(tmp_path, text):
    return run_yaml_text(tmp_path, text, {})


ANSWER = [(10, "ana"), (12, "ben"), (20, "ana"), (22, "ben")]


def test_a_blueprint_gives_each_task_a_unit_with_its_skill(tmp_path):
    assert served(play(tmp_path, SHOP)) == ANSWER


def test_the_builder_gives_the_same(tmp_path):
    app = SimulationContext("S", factor=0, random_seed=7)
    app.add_resource(
        "techs", units={"ana": {"skills": ["phone", "laptop"]}, "ben": PHONES["ben"]}
    )
    app.add_arrival(
        "orders",
        gap=1,
        spawn="repair",
        max_events=4,
        first_at=0,
        attributes={"device": Sequence(gen="sequence", start=0)},
    )

    @app.task(
        resource_id="techs",
        skill="'laptop' if attr.device < 2 else 'phone'",
        service_time=10,
    )
    def repair(task_id):
        return Template({"by": {"gen": "expr", "expr": "unit.name"}})

    records = [
        (row["sim_ts"], row["value"]["by"])
        for row in run_builder(app, 100)
        if row["stream_type"] == "event" and "by" in row["value"]
    ]
    assert records == ANSWER


def test_a_constant_skill_is_text_in_quotes_of_its_own(tmp_path):
    text = SHOP.replace("\"'laptop' if attr.device < 2 else 'phone'\"", "\"'laptop'\"")
    assert {who for _, who in served(play(tmp_path, text))} == {"ana"}


def test_the_skill_is_kept_when_the_task_asks_again(tmp_path):
    text = """
simulation: {sim_id: S, factor: 0}
run: {until: 100}
resources:
  techs:
    units: {ana: {skills: [first]}, ben: {skills: [later]}}
    queue: priority
    preempt: true
arrivals:
  slow: {spawn: slow, initial: 1}
  fast: {spawn: fast, gap: 5, max_events: 1}
tasks:
  slow:
    resource: techs
    priority: 5
    skill: "'first' if t < 1 else 'later'"
    service_time: 20
    payload: {by: {gen: expr, expr: unit.name}}
  fast:
    resource: techs
    priority: 0
    skill: "'first'"
    service_time: 10
    payload: {fast: true}
"""
    # 5 of 20 seconds, then the urgent work until 15, then the other 15
    assert served(play(tmp_path, text)) == [(30, "ana")]


def test_a_computed_skill_that_no_unit_has_ends_the_run(tmp_path):
    outcome = play(tmp_path, SHOP.replace("else 'phone'", "else 'roof'"))
    assert "no unit has the skill 'roof'; the units have laptop, phone" in repr(
        outcome.error
    )


SKILL = "skill: \"'laptop' if attr.device < 2 else 'phone'\""


@pytest.mark.parametrize(
    "change, message",
    [
        ((SKILL, "skill: phone"), "write a skill that is always the same in quotes"),
        ((SKILL, "skill: \"'roof'\""), "no unit has the skill 'roof'"),
        ((SKILL, 'skill: "3"'), "a skill is a text, got 3"),
        ((SKILL, "skill: the phone"), "skill is an expression, such as attr.device"),
        ((", ben: {skills: [phone]}", ", ben: {skills: []}"), "skills"),
        (
            ("{units: {ana: {skills: [phone, laptop]}, ben: {skills: [phone]}}}", "{}"),
            "the resource has no units",
        ),
        (("resource: techs", "resource: [techs, desk]"), "needs one resource"),
        (
            ("resource: techs", "resource: techs\n    seize: desk"),
            "does not go with a seize",
        ),
        (
            ("resource: techs", "resource: techs\n    wait: {request: desk}"),
            "does not go with a request in its wait",
        ),
        (("resource: techs", "resource: {of: [techs, desk], key: t}"), "by its name"),
    ],
)
def test_a_wrong_blueprint_is_refused_at_its_line(tmp_path, change, message):
    path = tmp_path / "model.yaml"
    assert change[0] in SHOP
    text = SHOP.replace(*change).replace("resources:\n", "resources:\n  desk: {}\n")
    path.write_text(text)
    with pytest.raises(ValueError, match=message) as caught:
        SimulationContext.from_yaml(path)
    assert "model.yaml:" in str(caught.value)


@pytest.mark.parametrize(
    "settings, message",
    [
        ({"skill": "phone"}, "write a skill that is always the same in quotes"),
        ({"skill": "'roof'"}, "no unit has the skill 'roof'"),
        ({"skill": "'x'", "resource_id": "desk"}, "the resource has no units"),
        ({"skill": "'x'", "resource_id": ["techs", "desk"]}, "needs one resource"),
        ({"skill": "'x'", "seize": "desk"}, "does not go with a seize"),
    ],
)
def test_the_builder_refuses_the_same(settings, message):
    app = SimulationContext("S", factor=0)
    app.add_resource("techs", units=PHONES)
    app.add_resource("desk", 1)
    with pytest.raises(ValueError, match=message):
        app.task(name="repair", service_time=1, **{"resource_id": "techs", **settings})(
            lambda task_id: {}
        )
        app.run(until=1)


def test_a_full_line_does_not_turn_away_work_for_a_free_unit(tmp_path):
    """Two phones and a laptop come, and one may wait. Ben is free for the laptop."""
    path = tmp_path / "desk.yaml"
    path.write_text("""
simulation: {sim_id: S, factor: 0}
resources:
  techs: {queue_limit: 1, units: {ana: {skills: [phone]}, ben: {skills: [laptop]}}}
arrivals:
  jobs:
    {dist: constant, value: 1, max_events: 4, spawn: fix, attributes: {n: {gen: sequence, start: 0}}}
tasks:
  fix:
    resource: techs
    skill: "'laptop' if attr.n == 2 else 'phone'"
    service_time: 100
    payload: {by: {gen: expr, expr: unit.name}}
run: {until: 1000}
""")
    app = SimulationContext.from_yaml(path)
    sink = Kept()
    app.add_egress(sink)
    app.run()
    found = [
        (each["key"], each["value"].get("status") or each["value"]["by"])
        for each in sink.records
        if each["value"].get("status") != "started"
    ]
    assert ("jobs-3", "ben") in found and ("jobs-2", "ana") in found
    assert ("jobs-4", "balked") in found  # the third phone
    env, techs = build(PHONES, queue_limit=0)
    log = []
    env.process(serve(env, techs, "a", "laptop", log))
    env.process(serve(env, techs, "b", "phone", log))
    env.run(until=5)
    assert [who for _, _, who in log] == ["ana", "ben"]
    with pytest.raises(QueueFull):
        techs.request(skill="phone")
